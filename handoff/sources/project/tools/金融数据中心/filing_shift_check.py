"""Independently parse each instance in document order and check both reference amounts against actual dated facts."""
import re,hashlib,argparse
from xml.parsers import expat
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from center import guard,sha,read,check,M,V,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_shift_facts import ALL,TRIAL,SCOPE,FULL,REPORT,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'期间原件独立复读'/sha(SCRIPT)[:16]
PROOF=OUT/'全组.json'
FIRST=OUT/'试算引用.json'
POLICY=dict(BASE,判断规则='按XML事件和命名空间、计量单位、实际上下文与主体独立核对。分别匹配季包和供应商的数值、单位与日期。多个同额标签、混合金额和原件其他日期出现同值分别保留。核对表单标志不依据修订日期反推。',
    独立验收='按SGML文件名与类型截取唯一实例，逐个解析原始元素。用日期与主体集合回放全量字段，不用主程序的遍历、筛选和分类函数。对应金额仅供调查，不更正。')
def parse(raw):
    parts=[]
    for b in re.split(rb'(?m)^<DOCUMENT>\r?$',raw)[1:]:
        header,_,body=b.partition(b'<TEXT>')
        if re.search(rb'(?im)^<TYPE>EX-101\.INS\s*$|^<FILENAME>[^\n]*_htm\.xml\s*$',header):
            payload=body.partition(b'</TEXT>')[0].strip()
            for tag in [b'XML',b'XBRL']:
                if payload.startswith(b'<'+tag+b'>') and payload.endswith(b'</'+tag+b'>'):
                    payload=payload[len(tag)+2:-len(tag)-3].strip()
            parts.append((re.search(rb'<SEQUENCE>(\d+)',header)[1].decode(),payload))
    check(len(parts)==1,'唯一实例')
    seq,xml=parts[0]
    frames=[];contexts={};units={};records=[];declared=defaultdict(list);order=-1
    parser=expat.ParserCreate(namespace_separator='|')
    def reject(*args):raise ValueError('不接受外部实体与文档类型')
    parser.StartDoctypeDeclHandler=reject
    parser.ExternalEntityRefHandler=reject
    def element(name,attr):
        nonlocal order
        uri,_,tag=name.rpartition('|')
        if len(frames)==1:order+=1
        if len(frames)>=2 and frames[1][1]=='context' and tag in ('segment','scenario'):frames[1][4].add('dim')
        frames.append([uri,tag,attr,[],set(),{}])
    def finish(name):
        uri,tag,attr,content,flags,children=frames.pop()
        s=''.join(content).strip() or None
        if len(frames)>=2 and tag in ('identifier','instant','measure'):
            frames[1][5][tag]=s
        if len(frames)!=1:return
        if tag=='context':
            check(attr['id'] not in contexts,'语境重用')
            contexts[attr['id']]=(children['identifier'],children.get('instant'),'dim' in flags)
        elif tag=='unit':units[attr['id']]=children.get('measure')
        elif 'contextRef' in attr:
            if tag in ('Assets','StockholdersEquity','Liabilities','EquityAttributableToOwnersOfParent') and ('us-gaap/' in uri or 'ifrs-full' in uri):
                records.append((order,uri,tag,attr,s))
            if tag in ('DocumentPeriodEndDate','DocumentType','EntityCentralIndexKey','EntityRegistrantName','AmendmentFlag') and '/dei/' in uri:
                declared[tag].append((order,attr['contextRef'],s))
    parser.StartElementHandler=element
    parser.EndElementHandler=finish
    parser.CharacterDataHandler=lambda s:frames[-1][3].append(s) if frames else None
    parser.Parse(xml,True)
    meta={k:[[i,c,contexts[c][0],contexts[c][2],s] for i,c,s in v] for k,v in declared.items()}
    facts=[]
    for i,uri,tag,a,s in records:
        ref=a['contextRef'];issuer,day,dim=contexts[ref]
        u=units[a['unitRef']]
        check(u.startswith('iso4217:'),'原单位')
        facts.append(dict(ordinal=i,tag=tag,uri=uri,context=ref,cik=issuer,day=day,dimensioned=dim,
                 unit=u[8:],value=s,decimals=a.get('decimals')))
    return dict(seq=seq,raw=hashlib.sha256(xml).hexdigest(),facts=facts,meta=meta,contexts=len(contexts))
def labels(d,x):
    group=d['meta'];entity=x['cik'];end=x['reportperiod']
    def extract(name):return sorted({s for _,_,c,dim,s in group.get(name,[]) if c==entity and not dim and s})
    v=[z for z in d['facts'] if z['tag']==x['tag']]
    agg=[z for z in v if not z['dimensioned']]
    own=[z for z in agg if z['cik']==entity]
    day=[z for z in own if z['day']==end]
    def matches(record,key,unit):
        return bool(record['value'] and x[key] and record['unit']==x[unit] and Decimal(record['value'])==Decimal(x[key]))
    sec={z['day'] for z in own if matches(z,'amount','unit')}
    vendor={z['day'] for z in own if matches(z,'original','currency')}
    days=extract('DocumentPeriodEndDate')
    if len(day)==1:
        r=day[0]
        label='CONTEXT_MATCH' if days==[end] else 'REPORT_DATE_REVIEW'
        if end not in sec:label='AMOUNT_CONFLICT'
        if r['unit']!=x['unit']:label='UNIT_CONFLICT'
        if not r['value'] or not x['amount']:label='EMPTY'
    elif len(day)>1:label='MULTIPLE_CONTEXTS'
    else:label='END_ABSENT' if own else 'OTHER_ENTITY' if agg else 'DIMENSIONED_ONLY' if v else 'NO_STANDARD_FACT'
    dup='NOT_REPEATED'
    if len(day)>1:
        values={(z['unit'],Decimal(z['value']) if z['value'] else None) for z in day}
        dup='CONFLICT' if len(values)!=1 else 'SAME_CONTEXT_REPEAT' if len({z['context'] for z in day})==1 else 'DISTINCT_CONTEXT_SAME_AMOUNT'
    conflict=(end in vendor and end not in sec and bool(sec))
    form=extract('DocumentType');flags=extract('AmendmentFlag')
    expected=x['original_form']
    am=expected.endswith('/A')
    agrees=flags==[str(am).lower()] and (form==[expected] or (am and form==[expected[:-2]]))
    ref=dict(state=label,scope=x['assessment'],ordinals=[z['ordinal'] for z in day],other_equal_ends=sorted(sec-{end}),
           source_entity=entity==x['issuer'],declared=extract('EntityCentralIndexKey'),days=days,form=form,amended=flags,
           unit_name_match=x['unit']==x['currency'],vendor_same_number=bool(x['amount'] and x['original'] and Decimal(x['amount'])==Decimal(x['original'])),
           other_issuers=sorted({z['cik'] for z in agg}-{entity}))
    return ref,dict(duplicate=dup,package_dates=sorted(sec),vendor_dates=sorted(vendor),vendor_on_day=end in vendor,
       package_on_day=end in sec,other_day_package=conflict,form_consistent=agrees,period_consistent=days==[end],
       context_entity=bool(day),entity_declared=ref['declared']==[entity],same_issuer=ref['source_entity'])
def run(full):
    report,src,dest=(ALL,FULL,PROOF) if full else (TRIAL,REPORT,FIRST)
    guard(dest,4<<30)
    q=read(report);c=read(SCOPE);basis=read(src)
    check(q['plan']==sha(PLAN) and q['snapshot']==V and q['version']==RULE and sha(src)==q['source'] and
       q['scope']==sha(SCOPE)==basis['scope'] and q['docs'].keys()==basis['items'].keys(),'复核范围')
    independent={};results={};summary=Counter();samples=Counter();states=Counter()
    for k,row in basis['items'].items():
        f=Path(row['file']['path'])
        check(sha(f)==row['file']['digest'],'原文')
        doc=parse(f.read_bytes())
        check(doc==q['docs'][k],'原始元素 '+k)
        independent[k]=doc
    for i,x in enumerate(c['fields']):
        key=x['possible_id']
        if key not in independent:continue
        ref,entry=labels(independent[key],x)
        check(ref==q['results'][str(i)],'坐标 '+str(i))
        results[str(i)]=entry
        states[ref['state']]+=1
        samples[entry['duplicate']]+=1
        summary.update(k for k,v in entry.items() if v is True)
    check(results.keys()==q['results'].keys() and states==q['counts'] and len(results)==(994 if full else 270),'定位')
    if full:
        first=read(FIRST)
        check(first['source']==sha(TRIAL) and all(results[i]==r for i,r in first['results'].items()),'优先组')
    record=dict(program=sha(SCRIPT),source=sha(report),scope=sha(SCOPE),plan=sha(PLAN),snapshot=V,version=RULE,
      policy=POLICY,duplicates=dict(samples),indicators=dict(summary),results=results,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(dest,record),samples,summary,flush=True)
    check(read(dest)==record,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--all-files',action='store_true')
    args=p.parse_args()
    with external_output_lock(M/'中心.lock'):run(args.all_files)

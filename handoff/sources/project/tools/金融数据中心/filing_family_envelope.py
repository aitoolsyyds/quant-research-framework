"""Separate attachment-count differences, XML absence and missing version positions."""
import re,hashlib
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,check,sha,read,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_family_complete import OUT as SOURCE,REPORT,SCOPE,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'完整版本附件差异复验'/sha(SCRIPT)[:16]
PROOF=OUT/'附件与断点.json'
POLICY=dict(BASE,目标='复核原始申报头及文件封装中的附件计数差异。逐条定位中间及后续版本缺口。',判断规则='按申报头、行首边界、附件号、文件名、类型、内容摘要及附加件说明核查。仅当原始件数完全相同且多出部分可逐一按 IDEA 标记、类型、名称、位置对账时标注附加件差异。序号不连续仅记录。',业务边界='数量相符不保证原申报没有遗漏。无唯一实例的修改件须进一步查正文及修订范围。不得据此认定没有金额变化。',完成条件='660 件与 758 个位置双向对账，所有未解决的封装与版本问题定位至申报号。')
def classify(total,rows):
    if total==len(rows):return 'COUNT_EQUAL'
    if total<1 or total>len(rows) or any(r[1] for r in rows[:total]):return 'REVIEW'
    for name,idea,kind in rows[total:]:
        if not idea or not ((kind=='XML' and re.fullmatch(r'R\d+\.(?:xml|htm)|FilingSummary\.xml|Show\.js|report\.css',name))
             or (kind=='EXCEL' and name in ('Financial_Report.xls','Financial_Report.xlsx')) or
             (kind=='ZIP' and re.fullmatch(r'\d{10}-\d\d-\d{6}-xbrl\.zip',name))):return 'REVIEW'
    return 'IDEA_EXTRA'
def run():
    guard(OUT,3<<30);doc=read(REPORT);cfg=read(SCOPE)
    check(sha(REPORT)=='338d08f56a34cc98723778a98034ed15af0145a9b3f4769d3c260a932e936fc6'
          and doc['scope']==sha(SCOPE) and cfg['plan']==sha(PLAN) and doc['files'].keys()==cfg['tasks'].keys(),'范围')
    a=('a.htm',False,'10-Q');b=('R42.htm',True,'XML')
    check(classify(1,[a,b])=='IDEA_EXTRA' and classify(2,[a,b])=='COUNT_EQUAL' and
          all(classify(n,v)=='REVIEW' for n,v in [(3,[a,b]),(1,[b,a]),(1,[a,a]),(1,[a,('R1.htm',True,'GRAPHIC')]),(1,[a,('z',True,'XML')])]),'反例')
    stats=Counter();gaps=defaultdict(list);phase=Counter();documents={};missing=set();affected=set()
    for r in doc['series']:
        check(len(r['values'])==len(r['chain']) and not r['eligible'],'时序')
        for i,(k,x) in enumerate(zip(r['chain'],r['values'])):
            if x is None:
                check(i not in (r['start'],r['target']),'端点缺证')
                stage='earlier' if i<r['start'] else 'middle' if i<r['target'] else 'later'
                gaps[k].append([r['rid'],i,stage]);phase[stage]+=1;affected.add(r['rid'])
    for k,digest in doc['files'].items():
        p=SOURCE/(k+'.json');d=read(p);f=Path(d['receipt']['path']);data=f.read_bytes()
        check(sha(p)==digest and hashlib.sha256(data).hexdigest()==d['receipt']['digest']
             and len(data)==cfg['tasks'][k]['size'] and sha(f.with_suffix('.txt.json'))==d['receipt']['source'],'原件')
        first,*parts=re.split(rb'(?m)^<DOCUMENT>\r?$',data)
        n,=re.findall(rb'(?m)^PUBLIC DOCUMENT COUNT:\s*(\d+)',first);n=int(n)
        docs=d['header']['docs'];rows=[];order=[];instances=[]
        check(len(docs)==len(parts)==len(re.findall(rb'(?m)^</DOCUMENT>\r?$',data)),'边界')
        for i,part in enumerate(parts,1):
            header,sep,s=part.partition(b'<TEXT>');body,end,_=s.partition(b'</TEXT>')
            def attr(key):
                value,=re.findall(rb'(?m)^<'+key+rb'>(.*)$',header);return value.decode().strip()
            seq=attr(b'SEQUENCE');kind=attr(b'TYPE');name=attr(b'FILENAME')
            check(sep and end and docs[seq]==dict(position=i,kind=kind,name=name,body_sha256=hashlib.sha256(body).hexdigest()),'单件')
            rows.append((name,b'<DESCRIPTION>IDEA:' in header,kind));order.append(int(seq))
            if kind=='EX-101.INS' or name.lower().endswith('_htm.xml'):instances.append(name)
        state=classify(n,rows);stats[state]+=1
        check((state=='COUNT_EQUAL')==d['header']['checks']['documents'] and (len(instances)==1)==(d['state']=='READ'),'分类')
        if not instances:missing.add(k)
        documents[k]=dict(declared=n,actual=len(parts),state=state,source=digest,instances=instances,
            absent_sequences=sorted(set(range(1,max(order)+1))-set(order)),gaps=gaps.get(k,[]),form=cfg['tasks'][k]['form'],
            references=[r['rid'] for r in doc['series'] if k in r['chain']],eligible=False)
    check(set(gaps)==missing and len(affected)==doc['coverage']['OBSERVED_WITH_GAP'] and len(documents)==660,'缺口')
    result=dict(program=sha(SCRIPT),policy=POLICY,source=sha(REPORT),plan=sha(PLAN),version=RULE,snapshot=V,
       counts=dict(stats),documents=documents,forms=dict(Counter(documents[k]['form'] for k in gaps)),phase=dict(phase),
       affected=sorted(affected),review=[k for k,r in documents.items() if r['state']=='REVIEW'],eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),stats,phase,len(affected),result['review'][:5]);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

"""Check each unresolved period against its actual instance contexts, separate from the quarterly package and Companyfacts."""
import argparse,re,hashlib
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from xml.etree import ElementTree as ET
from center import guard,sha,read,M,V,check,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_shift_review import SCOPE,REPORT,FULL,POLICY as BASE
from filing_shift_resume import accepted,path
SCRIPT=Path(__file__)
OUT=WORK/'期间原件主体与事实'/sha(SCRIPT)[:16]
TRIAL=OUT/'优先组.json'
ALL=OUT/'全组.json'
POLICY=dict(BASE,目标='对未充分解释的期末差异核对申报原件的会计主体、实际期末、标签、币种与金额，区分申报头主体与各行主体。',
 范围='优先引用和全组分别检查。以冻结字段序号回查，同一原始标签可对应多个研究维度，季包行数单独统计。',
 输入='同一唯一申报号、完整正文及附件、原始注册号、期间、币种与申报版本。同源转写不得重复计证。',
 判断规则='逐项列出原件标准命名空间的余额标签。区分合并、分部、其他主体与多重语境。保留实际报表期间和申报表单。按原单位直接比较十进制值，不按小数位数转换。禁止用相同金额反推日期。仅当报表期末及实际无维度标签与记录相符时视为期间一致线索。',
 业务边界='财务标记与报表列示、供应商历史可用时点、会计沿革、证券资格独立核对。原件或报表本身亦可能有错，修订不回填。缺乏标签和只有分部数据的事实留待核对。',
 输出='每件申报的原始 XML 位置、文件摘要、主体、期间、单位、金额与每个字段的匹配及不一致状态。',
 独立验收='直接复查申报头与无维度标签，以独立解析方法复现主体、期间与金额；另核多主体和修订报告，不改写原数据。')
META={'EntityCentralIndexKey','DocumentPeriodEndDate','AmendmentFlag','DocumentType','EntityRegistrantName'}
TAGS={'Assets','StockholdersEquity','Liabilities','EquityAttributableToOwnersOfParent'}
def extract(raw,h):
    found=[]
    for seq,j in h['docs'].items():
        if j['kind']=='EX-101.INS' or j['name'].lower().endswith('_htm.xml'):
            found.append((seq,j))
    check(len(found)==1,'实例选择 '+h['submission'])
    seq,j=found[0]
    b=raw.split(b'<DOCUMENT>')[j['position']]
    s=b.split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0]
    check(hashlib.sha256(s).hexdigest()==j['body_sha256'],'附件摘要')
    m=re.fullmatch(rb'\s*<(XML|XBRL)>(.*?)</\1>\s*',s,re.S)
    x=(m[2] if m else s).strip()
    check(b'<!DOCTYPE' not in x and b'<!ENTITY' not in x,'不允许DTD')
    return seq,x

def decode(raw,h):
    seq,x=extract(raw,h)
    root=ET.fromstring(x)
    contexts={};units={};facts=[];meta=defaultdict(list)
    for e in root.findall('{*}context'):
        key=e.get('id')
        entity=e.find('{*}entity/{*}identifier')
        check(key and key not in contexts and entity is not None,'语境主体')
        dim=any(e.find('.//{*}'+v) is not None for v in ['scenario','segment'])
        contexts[key]=[entity.text.strip(),e.findtext('{*}period/{*}instant'),dim,entity.get('scheme')]
    for e in root.findall('{*}unit'):
        key=e.get('id')
        check(key and key not in units,'单位重复')
        if len(e)==1 and e[0].tag.endswith('}measure'):units[key]=e[0].text.strip()
    for i,e in enumerate(root):
        if '}' not in e.tag:continue
        uri,tag=e.tag[1:].split('}')
        if tag not in TAGS|META:continue
        ctx=e.get('contextRef')
        if not ctx:continue
        cik,day,dim,scheme=contexts[ctx]
        text=e.text.strip() if e.text else None
        if tag in META:
            if '/dei/' in uri:meta[tag].append([i,ctx,cik,dim,text])
            continue
        if not ('/us-gaap/' in uri or 'ifrs-full' in uri):continue
        check(day and scheme and scheme.endswith('/CIK'),'余额日期或标识')
        unit=units.get(e.get('unitRef'))
        check(unit and re.fullmatch(r'iso4217:[A-Z]{3}',unit),'货币单位')
        check(text is None or Decimal(text).is_finite(),'金额')
        facts.append(dict(ordinal=i,tag=tag,uri=uri,context=ctx,cik=cik,day=day,dimensioned=dim,
                     unit=unit.split(':')[1],value=text,decimals=e.get('decimals')))
    return dict(seq=seq,raw=hashlib.sha256(x).hexdigest(),facts=facts,meta=dict(meta),contexts=len(contexts))
def compare(x,d):
    tag=x['tag'];cik=x['cik'];end=x['reportperiod']
    found=[v for v in d['facts'] if v['tag']==tag]
    plain=[v for v in found if not v['dimensioned']]
    issuer=[v for v in plain if v['cik']==cik]
    onday=[v for v in issuer if v['day']==end]
    amt=x['amount']
    def equals(v):
        return bool(amt and v['value'] and v['unit']==x['unit'] and Decimal(v['value'])==Decimal(amt))
    exact=[v for v in onday if equals(v)]
    others=sorted({v['day'] for v in issuer if v['day']!=end and equals(v)})
    def meta(tag):return sorted({r[-1] for r in d['meta'].get(tag,[]) if r[2]==cik and not r[3] and r[-1]})
    days=meta('DocumentPeriodEndDate');form=meta('DocumentType')
    declared=meta('EntityCentralIndexKey')
    flags=meta('AmendmentFlag')
    if not found:state='NO_STANDARD_FACT'
    elif not plain:state='DIMENSIONED_ONLY'
    elif not issuer:state='OTHER_ENTITY'
    elif not onday:state='END_ABSENT'
    elif len(onday)>1:state='MULTIPLE_CONTEXTS'
    elif not amt or onday[0]['value'] is None:state='EMPTY'
    elif onday[0]['unit']!=x['unit']:state='UNIT_CONFLICT'
    elif not exact:state='AMOUNT_CONFLICT'
    elif days!=[end]:state='REPORT_DATE_REVIEW'
    else:state='CONTEXT_MATCH'
    return dict(state=state,scope=x['assessment'],ordinals=[v['ordinal'] for v in onday],other_equal_ends=others,
       source_entity=x['issuer']==cik,declared=declared,days=days,form=form,amended=flags,unit_name_match=x['unit']==x['currency'],
       vendor_same_number=bool(x['original'] and amt and Decimal(x['original'])==Decimal(amt)),
       other_issuers=sorted({v['cik'] for v in plain if v['cik']!=cik}))
def run(all_files):
    ref=FULL if all_files else REPORT
    dest=ALL if all_files else TRIAL
    guard(dest,4<<30)
    data=read(ref);cfg=read(SCOPE)
    check(sha(SCOPE)==data['scope']=='76a4575ce51a80578f25d7451bf60afdb3a3cfa2f7b97872c0ab237571248859'
        and data['plan']==sha(PLAN) and data['version']==RULE and data['snapshot']==V,'绑定')
    keys=set(cfg['tasks']) if all_files else {k for k,v in cfg['rank'].items() if v<4}
    check(keys==set(data['items']),'原件')
    docs={};errors={}
    for k,v in data['items'].items():
        t=cfg['tasks'][k]
        check(accepted(t)==v['file'],'申报原件')
        try:docs[k]=decode(path(t).read_bytes(),v['header'])
        except (ValueError,ET.ParseError) as exc:errors[k]=str(exc)
    if errors:raise ValueError(errors)
    results={};pos=set();matrix=Counter();counts=Counter()
    for n,x in enumerate(cfg['fields']):
        k=x['possible_id']
        if k not in keys:continue
        item=compare(x,docs[k])
        results[str(n)]=item
        pos.add((x['pack'],x['num_line']))
        matrix[item['scope'],item['state']]+=1
        counts[item['state']]+=1
    check(len(results)==(994 if all_files else 270),'字段')
    if all_files:
        prior=read(TRIAL)
        check(all(results[i]==item for i,item in prior['results'].items()) and
            all(docs[k]==item for k,item in prior['docs'].items()),'优先范围漂移')
    result=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(ref),
       scope=sha(SCOPE),docs=docs,results=results,locators=len(pos),counts=dict(counts),
       cross=[[*k,v] for k,v in sorted(matrix.items())],eligible=False,corrected=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(save_new(dest,result),len(docs),len(pos),counts,flush=True)
    check(read(dest)==result,'读回')
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--all-files',action='store_true')
    a=p.parse_args()
    with external_output_lock(M/'中心.lock'):run(a.all_files)

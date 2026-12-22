"""Document-level review of the false-flag amount changes and independent LGND date replay."""
from pathlib import Path
import re,io,hashlib
from xml.etree import ElementTree as ET
from collections import Counter
from datetime import date
from decimal import Decimal
from center import M,V,guard,read,sha,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_amendment_timeline import SCOPE,FS,OUT as LOG,POLICY as BASE
from filing_amendment_family import OUT as INPUT
from filing_shift_facts import extract
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'修订说明及错年复核'/sha(SCRIPT)[:16]
PROOF=OUT/'声明核验.json'
TIMES=LOG/'时序-20.json'
POLICY=dict(BASE,目标='核对修订标记为假且金额变化的全部申报说明，独立逐项核对 LGND 的错年影响。',范围='8 组 20 件含 12 件修订。LGND 三版全部无分部美元 us-gaap 金额，另核三处财报正表值。',判断规则='人工判读单件说明，按申报号、原句和正文位置绑定。原报与最终更正件逐键对齐。中间版本按同标签、精度、币种和值检验移年假设，单列同年也能匹配的碰巧相同金额。',业务边界='只标识实际申报错误风险及影响。禁止泛化为其他文件统一调整年度。原值保留，供应商、许可、实际历史可用性和责任另核。')
NOTES={
'0000049728-15-000082':('FINANCIAL_RESTATEMENT','restates the Company','重述年度和季度财务报表'),
'0000886163-14-000119':('CERTIFICATION_ONLY','solely for the purpose of revising the certifications','声明只改认证附件，结构化日期与正表冲突'),
'0000886163-14-000124':('XBRL_DATE_CORRECTION','correcting coding errors in certain dates included in the XBRL','发行人明示修复上一版结构化日期'),
'0001166380-15-000101':('FINANCIAL_RESTATEMENT','to restate our unaudited condensed consolidated financial statements','半年及季度报表重述'),
'0001365555-17-000116':('FINANCIAL_RESTATEMENT','restated unaudited quarterly financial statements for the second quarter','第二季度重述'),
'0001365555-17-000117':('FINANCIAL_RESTATEMENT','restated unaudited quarterly financial statements for the third quarter','第三季度重述'),
'0001393905-15-000211':('ITEMS_10_14','being filed with respect to Items 10-14','未取到独立实例，不能直接认定金额未变'),
'0001393905-15-000537':('RETROACTIVE','to present on a retroactive basis','追溯反映诉讼及业务终止等后续事项'),
'0001393905-15-000542':('RETROACTIVE','to present on a retroactive basis','季度追溯及附注修订'),
'0001393905-16-000723':('ACCOUNTING_REVIEW','re-evaluated its historical and then current practices','重评资产及报酬会计处理，三项观察值与前件一致'),
'0001275187-15-000005':('FINANCIAL_REVISION','this Amendment revises previously issued financial statements','先前报表费用确认等修正'),
'0001275187-15-000011':('ADMINISTRATIVE_REFILE','solely to refile Amendment No. 1','附件版本行政更正，五项观察值与前件一致')}
def money(raw,h):
    seq,xml=extract(raw,h);parser=ET.iterparse(io.BytesIO(xml),events=['start-ns','end'])
    namespaces={v[0] for event,v in parser if event=='start-ns' and v[1]=='http://www.xbrl.org/2003/iso4217'}
    top=parser.root
    usd={e.get('id') for e in top.findall('{*}unit') if len(e)==1 and e[0].tag.endswith('}measure') and
         (e[0].text or '').strip() in {p+':USD' for p in namespaces}}
    periods={}
    for e in top.findall('{*}context'):
        if any(e.find('.//{*}'+n) is not None for n in ('scenario','segment')):continue
        issuer=e.find('{*}entity/{*}identifier')
        if issuer.text.strip()!='0000886163' or issuer.get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK'):continue
        part=e.find('{*}period')
        periods[e.get('id')]=(part.findtext('{*}startDate','').strip(),(part.findtext('{*}endDate') or part.findtext('{*}instant')).strip())
    facts={}
    for i,e in enumerate(top):
        ns,_,tag=e.tag[1:].partition('}');ctx=e.get('contextRef')
        if '/us-gaap/' not in ns or e.get('unitRef') not in usd or ctx not in periods or not (e.text or '').strip():continue
        key=(tag,*periods[ctx])
        check(key not in facts,'标签重复')
        facts[key]=dict(value=str(Decimal(e.text)),decimals=e.get('decimals'),context=ctx,pos=i,namespace=ns)
    return facts
def rows(text):
    a='Year Ended December 31, (in thousands, except share data) 2013 2012 2011 2010 2009'
    q='years ended December 31, 2013 and 2012 (in thousands). Quarter ended March 31 June 30 September 30 December 31 2013'
    i=text.index(a);j=text.index(q)
    annual=text[i:i+520];quarter=text[j:j+1900]
    match=re.search(r'Total revenues ([\d,]+) ([\d,]+).*?Cost of material sales ([\d,]+) ([\d,]+)',annual)
    def number(s):return int(s.replace(',',''))*1000
    out=list(map(number,match.groups()))
    for y in ('2013','2012'):
        m=re.search(y+r' Total revenues ((?:\$ [\d,]+ ){4})',quarter)
        out.append(number(m[1].split()[-1]))
    return dict(annual_offset=i,quarter_offset=j,amounts=out)
def year(d):return date.fromisoformat(d).replace(year=int(d[:4])+1).isoformat() if d else ''
def reconcile(tables,printed):
    base,mid,last=tables
    def val(t,k):return (t[k]['value'],t[k]['decimals']) if k in t else None
    check(len(base)==len(mid)==len(last)==455 and set(base)==set(last),'事实数量')
    outcomes=[];mapped=set()
    for key in sorted(base):
        name,b,e=key;shift=(name,year(b),year(e))
        v=val(base,key);check(v==val(last,key),'最终金额')
        hits=[k for k in (key,shift) if val(mid,k)==v]
        check(hits,'未解释事实')
        choice=hits[-1];mapped.add(choice)
        outcome='EITHER' if len(hits)==2 else 'YEAR_PLUS_ONE' if choice==shift else 'ORIGINAL_DATE'
        outcomes.append(dict(key=list(key),candidate=list(choice),before=base[key],intermediate=mid[choice],after=last[key],match=outcome))
    check(mapped==set(mid),'未双向覆盖')
    targets=[(tag,str(y)+start,str(y)+'-12-31') for tag,start in [('Revenues','-01-01'),('CostOfGoodsSold','-01-01'),('Revenues','-10-01')] for y in (2013,2012)]
    amounts=[int(Decimal(base[k]['value'])) for k in targets]
    check(all(doc['amounts']==amounts for doc in printed) and all(val(mid,(tag,year(b),year(e)))==val(base,(tag,b,e)) for tag,b,e in targets),'正文与实例')
    return outcomes,dict(Counter(x['match'] for x in outcomes))
def run():
    guard(OUT,3<<30);cfg=read(SCOPE);tl=read(TIMES);files=read(INPUT/'清单-20.json')
    check(sha(TIMES)=='9a86b5920a743386e6e2916562541bf38874d2a2a83e43ac7047657cebe03078' and
          sha(INPUT/'清单-20.json')==tl['input'] and tl['scope']==sha(SCOPE) and cfg['facts']==sha(FS) and sha(PLAN)==cfg['plan'],'前件')
    lg=cfg['groups']['0000886163-14-000031'];notes={};values={};html={}
    for k,h in tl['files'].items():
        d=LOG/(k+'.json');record=read(d);t=cfg['tasks'][k];ref=files['files'][k]
        check(sha(d)==h and ref==record['receipt'],'摘要')
        if not t['form'].endswith('/A') and k not in lg:continue
        head,texts=parse(t,ref);p,=head['primary'];text=texts[p]
        if k in lg:
            values[k]=money(Path(ref['path']).read_bytes(),head);html[k]=rows(text)
        if t['form'].endswith('/A'):
            code,phrase,reason=NOTES[k];i=record['body_offset']
            j=text.index(phrase,i,i+4400)
            check(text[i:i+1400]==record['excerpt'] and text[i:i+16].lower()=='explanatory note','正文定位')
            notes[k]=dict(code=code,reason=reason,document=head['docs'][p],start=i,mark=j,phrase=phrase,context=text[i:j+300])
    check(set(notes)==set(NOTES),'修订范围')
    paired,counts=reconcile([values[k] for k in lg],[html[k] for k in lg])
    changed=[r for r in tl['series'] if r['state']!='SAME']
    check(len(changed)==30 and {r['rid'] for r in changed if r['usage']}=={132866},'历史依赖')
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,source=sha(TIMES),notes=notes,
          changed=changed,dates=counts,lgnd=lg,statements=html,pairs=paired,eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),counts);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

"""Check duplicate disclosures using printed years and explicit units. Never rewrite a fact."""
import re
from decimal import Decimal
from collections import Counter
from pathlib import Path
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_cross_envelope import OUT as ATT,DATES,SCOPE,PRIOR,DOCS,POLICY as BASE
from filing_cross_timeline import NOTES
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'原表列示精度及特殊日期'/sha(SCRIPT)[:16]
PROOF=OUT/'列示复核.json'
END='1101-dc67d7913061e9c8.json'
POLICY=dict(BASE,目标='复查同期同概念同单位的重复金额，按实际年列与标注单位定位异值。区分 8-K 事件日、报表期间及日期未知的注册文件。',判断规则='两个金额须分别与有明确单位及年份的原文一致，另按十进制精度区间判断兼容性。相切、冲突、无单位和无年份均不得默认相同。',业务边界='只解释披露精度。不同概念和不同期间不得拼接，不修正旧值。',完成条件='所有多值命中和日期差异有可回查依据。正文仍不支持者保持待核。')
def compatible(terms):
    ranges=[]
    for value,places in terms:
        if places is None or not re.fullmatch(r'-?\d+|INF',places):return 'NO_PRECISION'
        half=Decimal(0) if places=='INF' else Decimal(10)**(-int(places))/2
        ranges.append((value-half,value+half))
    lo=max(r[0] for r in ranges);hi=min(r[1] for r in ranges)
    if lo>hi:return 'DISJOINT'
    if lo==hi:return 'BOUNDARY'
    return 'OVERLAP'
def primary(cfg,k):
    q=read(DOCS/(k+'.json'));h,txt=parse(cfg['tasks'][k],q['receipt']);seq=h['primary'][0]
    return txt[seq],dict(seq=seq,digest=h['docs'][seq]['body_sha256'])
def column(s,years,offset,pattern,scale):
    section=s[offset:offset+430]
    match=re.search(pattern,section)
    check(match and len(years)==len(match.groups()) and len(set(years))==len(years) and years.count('2017')==1,'年列')
    j=years.index('2017');value=Decimal(match[j+1].replace(',',''))*scale
    return dict(offset=offset,year=2017,years=years,column=j,printed=match[j+1],scale=scale,value=str(value),excerpt=section[:match.end()])
def dxp(cfg,k,e,r):
    check(k in ('0001020710-19-000023','0001020710-20-000015') and e['scope']=='CONCEPT' and e['cik']=='0001020710' and
       e['start_day']=='2017-01-01' and e['end_day']=='2017-12-31' and e['unit']=='USD' and e['tag']=='RevenueFromContractWithCustomerExcludingAssessedTax','特定范围')
    s,ref=primary(cfg,k)
    a=s.index('Consolidated Statements of Earnings Data: Sales')
    b=s.rindex('Years Ended December 31',0,a)
    check('(in thousands, except per share amounts)' in s[b:a],'千元列示')
    precise=column(s,re.findall(r'\b20\d\d\b',s[b:a]),b,r'Sales'+r' \$ ([\d,]+)'*5+r' Gross Profit',1000)
    c=s.index('revenues and property and equipment by geographical location are as follows (in millions)')
    d=s.index('Revenues United States',c)
    check('Canada' in s[d:d+160] and 'Other' in s[d:d+160],'地域合计')
    rounded=column(s,re.findall(r'\b20\d\d\b',s[c:d]),c,r'Total'+r' \$ ([\d,]+)'*3+r' \(1\) Other includes',1000000)
    check({(v['value'],str(-len(str(v['scale']))+1)) for v in (precise,rounded)}=={(hit[-1],places) for hit,places in zip(r['hits'],r['decimals'],strict=True)}
        and precise['value']==e['raw_value'] and precise['value']!=rounded['value'],'列示与标签')
    return dict(primary=ref,precise=precise,rounded=rounded,eligible=False)
def run():
    guard(OUT,3<<30)
    doc=DOCS/('归档对照-'+END);dates=DATES/('期末复验-'+END);env=ATT/('封装复验-'+END)
    a=read(doc);b=read(dates);c=read(env);cfg=read(SCOPE)
    check(sha(env)=='dfc82aeaf0c27f1d65942ce4e8e7a5b8ef7e87a9b4a5234ee1ed724895970c6f' and sha(dates)==c['dates'] and sha(doc)=='13acc29a26ba339e8b17486037e00872474e8d3f383a3bb9d9987abf0bf8baeb'
        and sha(SCOPE)==a['source']==b['source']==c['source'] and a['files'].keys()==b['files'].keys()==c['files'].keys()==cfg['tasks'].keys(),'原件范围')
    check([compatible([(Decimal(0),'0'),(Decimal(n),'0')]) for n in ('0.5','1','1.1')]==['OVERLAP','BOUNDARY','DISJOINT']
        and compatible([(Decimal(1),None)])=='NO_PRECISION','边界反例')
    special={'0000949157-17-000061':('GUARANTOR_DISCLOSURE',['Date of report (Date of earliest event reported): July 28, 2017','provide supplemental guarantor financial information','three months ended March 31, 2017']),
      '0001571049-16-018151':('SEGMENT_RECAST',['Date of report (Date of earliest event reported): September 9, 2016','for the year ended September 26, 2015','change in the Company’s reportable segments'])}
    positions=[];issues={};counts=Counter();raw_count=0
    for k,h in a['files'].items():
        path=DOCS/(k+'.json');check(sha(path)==h,'原件摘要');q=read(path)
        for r in q['results']:
            i=r['rid'];e=cfg['events'][i];raw_count+=1
            check(e['acc']==k and r['status']==a['states'][i] and len(r['hits'])>0,'定位')
            if len(r['hits'])<2:continue
            nums=[(Decimal(x[-1]),z) for x,z in zip(r['hits'],r['decimals'],strict=True)]
            same=len({n for n,z in nums})==1
            state='EQUAL' if same else compatible(nums)
            proof=None
            if not same:
                check(state=='OVERLAP' and r['status']=='AMBIGUOUS','异值')
                proof=dxp(cfg,k,e,r);state='PRINTED_PRECISION'
            counts[state]+=1
            positions.append(dict(i=i,filing=k,state=state,proof=proof,eligible=False))
        if k not in b['issues']:continue
        f=DATES/(k+'.json');check(sha(f)==b['files'][k],'日期')
        v=read(f);state=v['cover'];ref=None;excerpts=[]
        if k in special:
            state,terms=special[k];s,ref=primary(cfg,k)
            excerpts=[[s.index(w),w] for w in terms]
        elif k==read(NOTES)['lgnd'][1]:
            check(v['labels'][0][2:]==['2013-12-31','2014-12-31'],'已知错年')
            state='KNOWN_CONTEXT_YEAR_ERROR'
        elif state=='UNREVIEWED':
            check(v['form']=='F-1/A' and not v['index'] and not v['labels'],'未知日期')
            state='NO_DOCUMENT_PERIOD'
        issues[k]=dict(state=state,ref=ref,excerpts=excerpts,eligible=False)
    check(raw_count==3065 and counts=={'EQUAL':36,'PRINTED_PRECISION':2} and len(issues)==10,'总数')
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),snapshot=V,version=RULE,source=sha(SCOPE),documents=sha(doc),
       dates=sha(dates),envelope=sha(env),notes=sha(NOTES),duplicate_counts=dict(counts),positions=positions,issues=issues,eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),counts,Counter(v['state'] for v in issues.values()));check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

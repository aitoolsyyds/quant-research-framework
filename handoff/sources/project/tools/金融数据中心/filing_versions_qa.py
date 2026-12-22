"""Independently re-select original and subsequent Companyfacts observations by issuer and interval."""
from pathlib import Path
from collections import defaultdict,Counter
from datetime import date,timedelta
from decimal import Decimal
from itertools import groupby
from operator import itemgetter
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_versions_facts import FIELDS,PAIRS,STATS,ROWS,BINDING,config,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'原披露与后续逐项复核'/sha(SCRIPT)[:16]
PROOF=OUT/'字段复核.json'
POLICY=dict(BASE,独立验收='分主体按期末和起始日重建候选集合。独立核对每项原值及后续披露的全部位置，不使用金额选择标签。按原始行号检查资产是否实际使用。')
CONCEPTS={'GrossProfit':'gp','Assets':'assets','Revenues':'revenue','SalesRevenueNet':'revenue','Revenue':'revenue',
 'RevenueFromContractWithCustomerIncludingAssessedTax':'revenue','RevenueFromContractWithCustomerExcludingAssessedTax':'revenue',
 'CostOfRevenue':'cor','CostOfGoodsSold':'cor','CostOfSales':'cor','CostOfGoodsAndServicesSold':'cor'}
def stream(cur):
    while rows:=cur.fetchmany(4096):
        yield from rows
def grouped(cur):
    for cik,rows in groupby(stream(cur),key=itemgetter(0)):
        yield cik,[x[1:] for x in rows]
def next_group(it):
    return next(it,('~',[]))
def classify(row,pool,follow):
    (n,item,acc,form,day,end,dim,prev,unit,old,latest,fp,revision,alias,legacy,identity)=row[:16]
    begin=None
    if item=='assets':span=True
    elif not prev:span=None
    else:
        start=date.fromisoformat(prev)
        begin=(start+timedelta(days=1)).isoformat()
        days=(date.fromisoformat(end)-start).days
        span=75<=days<=105 if dim=='ARQ' else 350<=days<=380
    changes='MISSING_KEY' if not revision else 'FISCAL_LABEL' if fp!=revision else 'MISSING_FIELD' if latest is None else 'SAME' if old==latest else 'DIFFERENT'
    hits=pool.get((item,acc,end,begin),[]) if span else []
    aligned=[v for v in hits if v[0:2]==(day,form)]
    local=[v for v in aligned if v[4]==unit]
    pointer=(None,)*5
    candidates=[]
    if not acc:state='NO_FILING'
    elif not span:state='PERIOD_REVIEW'
    elif not hits:state='NO_PERIOD_TAG'
    elif not aligned:state='FORM_OR_DATE'
    elif len(aligned)>1:state='MULTIPLE'
    elif not local:state='UNIT'
    else:
        original=local[0]
        pointer=original[2:]
        ns,tag,cc,pos,amount=pointer
        value=Decimal(amount)
        state='ORIGINAL' if old==value else 'MR_ONLY' if changes=='DIFFERENT' and latest==value else 'AMOUNT_REVIEW'
        for other,when,kind,seq,num in follow[ns,tag,cc,end,begin]:
            if when<=day or other==acc:continue
            candidates.append((n,item,other,when,kind,ns,tag,cc,seq,begin,end,num,Decimal(num)==old,None if latest is None else Decimal(num)==latest))
    new=[x[3] for x in candidates if x[-1]]
    old_count=sum(v[-2] for v in candidates)
    expected=(begin,span,changes,len(hits),len(aligned),len(local),*pointer,len(candidates),len({v[2] for v in candidates}),
        len({Decimal(v[11]) for v in candidates}),len(new),old_count,min(new,default=None),state,alias is not None or legacy!=unit or identity!='P')
    if expected!=row[16:]:raise ValueError('定位差异 '+str((n,item,expected,row[16:])))
    return state,candidates
def controls():
    base=(1,'revenue','aa','10-Q','2020-05-02','2020-03-31','ARQ','2019-12-31','USD',10,20,'2020-Q1','2020-Q1',None,'USD','P')
    rec=('2020-05-02','10-Q','us-gaap','Revenues','USD','11','10')
    extra={('us-gaap','Revenues','USD','2020-03-31','2020-01-01'):[('bb',d,'10-Q','15','20') for d in ('2020-05-01','2020-05-02','2020-05-03')]}
    hits={('revenue','aa','2020-03-31','2020-01-01'):[rec]}
    expected=('2020-01-01',True,'DIFFERENT',1,1,1,*rec[2:],1,1,1,1,0,'2020-05-03','ORIGINAL',False)
    name,items=classify(base+expected,hits,extra)
    check(len(items)==1 and items[0][3]=='2020-05-03','时点反例')
    for i,x in [(1,'cor'),(2,'cc'),(3,'10-K'),(4,'2020-05-03'),(5,'2020-03-30'),(7,'2020-01-01'),(8,'EUR'),(9,20),(12,'2019-Q4')]:
        bad=list(base);bad[i]=x
        try:classify(tuple(bad)+expected,hits,extra)
        except ValueError as e:check(str(e).startswith('定位差异'),'异常类型')
        else:raise ValueError('未识别反例')
    return 10
def run():
    guard(OUT,5<<30)
    doc=read(STATS);cfg=read(BINDING)
    check(sha(STATS)=='b415eb36e5e2769109b149e65269feb507cb70a5b273bb18700ef220cf1547d5' and cfg==config() and
        doc['binding']==sha(BINDING) and doc['fields']==sha(FIELDS) and doc['pairs']==sha(PAIRS),'数据')
    tests=controls();counts=Counter();keys=Counter();n_later=0;issuers=0
    with connect() as db:
        q=db.execute
        q('set threads=2')
        db.read_parquet(list(cfg['loc'].values()),hive_partitioning=False).create_view("l")
        db.read_parquet(str(FIELDS)).create_view('f')
        db.read_parquet(str(PAIRS)).create_view('p')
        db.read_parquet(str(ROWS)).create_view('r')
        check(q("""select count(*) from (select ordinal,unnest(case when reads_assets then
          if(reads_gp,['assets','gp'],['assets','revenue','cor']) else ['revenue','cor'] end) item from r
          except select ordinal,item from f)""").fetchone()==(0,),'角色')
        check(q("select count(*),count(distinct (ordinal,item)) from f").fetchone()==(359812,359812),'字段数')
        source=grouped(db.cursor().execute("""select cik,tag,acc,end_day,start_day,filed_day,form_name,taxonomy_ns,unit,position_idx,raw_value
            from l where cik in (select distinct cik from f) order by cik"""))
        prior=grouped(db.cursor().execute("""select cik,ordinal,item,acc,original_form,date,reportperiod,dimension,previous_period,issuer_currency,
           old_value,mr_value,fiscalperiod,mr_fp,category,currency,link_state,begin_day,span_ok,version_status,same_period,correct_report,
           in_unit,taxonomy_ns,tag,unit,position_idx,raw_value,later_rows,later_filings,later_values,new_hits,old_hits,first_observed,support,caution
           from f order by cik"""))
        newer=grouped(db.cursor().execute("""select cik,ordinal,item,acc,filed_day,form_name,taxonomy_ns,tag,unit,position_idx,
           start_day,end_day,raw_value,keeps_original,matches_mr from p order by cik"""))
        a,rows=next_group(source);b,expected=next_group(newer)
        for cik,claims in prior:
            check(a>=cik and b>=cik,'主体顺序')
            issuers+=1
            pool=defaultdict(list);follow=defaultdict(list)
            if a==cik:
                for tag,acc,end,start,day,form,ns,unit,pos,val in rows:
                    if tag in CONCEPTS:
                        pool[CONCEPTS[tag],acc,end,start].append((day,form,ns,tag,unit,pos,val))
                        follow[ns,tag,unit,end,start].append((acc,day,form,pos,val))
                a,rows=next_group(source)
            actual=[]
            for r in claims:
                state,candidates=classify(r,pool,follow)
                counts[state]+=1;keys[r[1]]+=1
                actual.extend(candidates)
            check(Counter(actual)==Counter(expected if b==cik else []),'后续原件 '+cik)
            n_later+=len(actual)
            if b==cik:b,expected=next_group(newer)
        check(a==b=='~' and dict(counts)==doc['summary'] and dict(keys)==doc['keys'] and n_later==doc['later'],'全量校验')
    result=dict(plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,source=sha(STATS),tests=tests,
        issuers=issuers,counts=dict(counts),keys=dict(keys),later=n_later,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),counts,n_later,issuers)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

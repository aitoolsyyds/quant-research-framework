"""Reconstruct all same-filing gross profit comparisons with chronological Python windows and exact decimal values."""
from pathlib import Path
from datetime import date,timedelta
from decimal import Decimal
from collections import Counter,defaultdict
from center import guard,M,V,check,read,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from filing_gp_periods import REPORT,DATA,SCREEN,Z,PRIOR,POLICY as BASE
from filing_period_audit import files

SCRIPT=Path(__file__)
PROOF=WORK/'毛利原报期间复核'/sha(SCRIPT)[:16]/'复核.json'
POLICY=dict(BASE,独立验收='按证券报送日顺序维护已见的季末与年末集合，日期切换前不入集合。用日历和精确十进制独立逐键重建全部期间、定位、计数与状态。按全量键和字段逐一核对，不能代替原报口径和时点验收。')
def stream(cur):
    while rows:=cur.fetchmany(8192):
        yield from rows

def prior(dim,year,q):
    if dim=='ARY':return ('ARY',year-1,4)
    if dim=='ART':return ('ARQ',year-1,q)
    if dim=='ARQ':return ('ARQ',year,q-1) if q>1 else ('ARQ',year-1,4)
    return None

def independent(row,seen,loc,known):
    ticker,day,dim,end,fp,gp,cik,acc,form,currency=row[:10]
    fy,period=fp.split('-')
    year=int(fy)
    quarter=4 if period=='FY' else int(period[-1])
    choices=seen.get(prior(dim,year,quarter),())
    prev=next(iter(choices)) if len(choices)==1 else None
    start=elapsed=None
    if prev:
        d=date.fromisoformat(prev)
        elapsed=(date.fromisoformat(end)-d).days
        start=(d+timedelta(days=1)).isoformat()
    candidates=loc.get((cik,acc),())
    ending=paired=hit=wrong=0
    refs=[]
    for ns,unit,pos,a,b,filed,kind,value in candidates:
        if b!=end:continue
        ending+=1
        ok=start is not None and start==a
        paired+=ok
        if filed!=day or kind!=form:continue
        if ok:refs.append((int(pos),ns,unit))
        if gp and Decimal(gp)==value:
            if ok:hit+=1
            elif start and a:wrong+=1
    pointer=refs[0] if len(refs)==1 else (None,None,None)
    if dim.startswith('MR'):state='REVISION_UNPROVEN'
    elif acc is None:state='NO_UNIQUE_FILING'
    elif (cik,acc) not in known:state='OUTSIDE_FACT_INDEX'
    elif not gp:state='BLANK_GROSS_PROFIT'
    elif not candidates:state='NO_DIRECT_TAG'
    elif not ending:state='OTHER_END'
    elif not choices:state='NO_PRIOR_PERIOD'
    elif len(choices)>1:state='MULTIPLE_PRIOR_PERIODS'
    elif elapsed not in (range(75,106) if dim=='ARQ' else range(350,381)):state='UNUSUAL_SPAN'
    elif not paired:state='OTHER_SPAN_SAME_VALUE' if wrong else 'NO_DIRECT_SPAN'
    elif not refs:state='FILING_REVIEW'
    elif len(refs)>1:state='MULTIPLE_FACTS'
    elif not hit:state='NUMBER_REVIEW'
    elif pointer[2]!=currency:state='DIRECT_UNIT_REVIEW'
    else:state='DIRECT_VALUE_MATCH'
    return (len(choices),prev,elapsed,not gp,len(candidates),ending,paired,len(refs),hit,wrong,*pointer,state),(dim,year,quarter)

def run():
    guard(PROOF,4<<30)
    rec=read(REPORT)
    check(sha(REPORT)=='877029ff7bc17eab62b90ceccbf2ae8a560d06ed4b270259f080128ff87cafef'
        and rec['data']==sha(DATA) and rec['raw']==sha(SCREEN) and rec['source']==sha(PRIOR) and rec['amounts']==sha(Z)
        and rec['plan']==sha(PLAN) and rec['version']==RULE and rec['snapshot']==V,'来源')
    _,_,parts=files()
    raw={p:h for p,h in read(SCREEN)['partitions'].items() if '/fundamentals/' in p}
    check(len(raw)==37 and all(sha(Path(f))==h for f,h in raw.items()),'财报')
    stats=Counter();counts=Counter();examples={};totals=Counter()
    with connect() as db:
        for name,p in [('f',list(raw)),('a',list(read(Z)['parts'])),('t',str(DATA)),('l',list(parts.values()))]:
            db.read_parquet(p,hive_partitioning=False).create_view(name)
        sql=db.execute
        known=set(sql('select distinct cik,acc from l').fetchall())
        loc=defaultdict(list)
        for c,k,ns,u,i,a,b,fd,form,amt in stream(sql("""select cik,acc,taxonomy_ns,unit,position_idx,start_day,end_day,filed_day,form_name,raw_value
                from l where tag='GrossProfit'""")):
            loc[c,k].append((ns,u,i,a,b,fd,form,Decimal(amt)))
        check(sum(map(len,loc.values()))==449396,'事实数')
        for v in ('f','t',"a where field='assets'"):
            check(sql('select count(*),count(distinct(ticker,date,dimension,reportperiod)) from '+v).fetchone()==(3245355,3245355),'键 '+v)
        rows=sql("""select f.ticker,f.date,f.dimension,f.reportperiod,f.fiscalperiod,f.gp,a.cik,a.possible_id,a.original_form,a.currency,
            versions,previous_period,span_days,missing_gp,labels,end_count,at_period,aligned,hits,other_span,position_idx,t.taxonomy_ns,reported_unit,state
            from f join a using(ticker,date,dimension,reportperiod) join t using(ticker,date,dimension,reportperiod)
            where a.field='assets' and (a.cik,a.possible_id,a.currency,a.security_id,a.link_state)
                 is not distinct from (t.cik,t.acc,t.currency,t.security_id,t.link_state) order by 1,2,3,4""")
        last=None
        for row in stream(rows):
            if last is None or row[0]!=last[0]:
                seen=defaultdict(set);deferred=[]
            elif row[1]!=last[1]:
                for slot,end in deferred:seen[slot].add(end)
                deferred.clear()
            last=row[:2]
            expect,slot=independent(row,seen,loc,known)
            if expect!=row[10:]:raise ValueError((row[:4],expect,row[10:]))
            if row[2] in {'ARQ','ARY'}:deferred.append((slot,row[3]))
            state=expect[-1]
            stats[row[2],state]+=1
            totals[state]+=1
            counts['empty' if not row[5] else 'nonzero' if Decimal(row[5]) else 'zero']+=1
            examples.setdefault(state,list(row[:4]))
    check(dict(totals)==rec['totals'] and [[a,b,n] for (a,b),n in sorted(stats.items())]==rec['stats'] and
         sum(counts.values())==3245355 and counts['empty']==151468 and totals['OTHER_SPAN_SAME_VALUE']==1207,'汇总')
    PROOF.parent.mkdir(parents=True,exist_ok=True)
    result=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(REPORT),
        states=dict(totals),by_value=dict(counts),example=examples,eligible=False,corrected=0)
    print(save_new(PROOF,result),counts,flush=True)
    check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

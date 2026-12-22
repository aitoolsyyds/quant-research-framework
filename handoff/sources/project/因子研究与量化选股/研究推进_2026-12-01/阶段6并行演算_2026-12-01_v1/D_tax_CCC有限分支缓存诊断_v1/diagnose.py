import bisect,calendar,hashlib,json,sys,resource
from datetime import date
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow as pa,pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
P=Path(__file__).resolve().parent;BASE=P.parent;BOARD=BASE.parents[1];C=json.loads((P/'diagnostic_contract.json').read_text())
for k in ['input_cache','quality_cache']:assert hashlib.sha256(Path(C[k]['path']).read_bytes()).hexdigest()==C[k]['sha256']
raw=pq.read_table(C['input_cache']['path']).to_pylist();quality={r['parquet_physical_ordinal']:r for r in pq.read_table(C['quality_cache']['path']).to_pylist()};assert len(raw)==108
master=pd.read_csv(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv',dtype=str,keep_default_na=False);cal=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=cal.session_date.astype(str).tolist();closes=pd.to_datetime(cal['close'],utc=True).tolist()
def clock(d):return closes[bisect.bisect_right(days,str(d))]
def month(d):return d.year*12+d.month-1
def endpoint(mm):y,m=divmod(mm,12);return date(y,m+1,calendar.monthrange(y,m+1)[1])
fields=['ebt','taxexp','revenue','cor','inventory','receivables','payables'];checks=[];finite=[];reasons={}
class Stop(Exception):pass
for sid in C['fixed_native_ids']:
 sec='SHARADAR:'+str(sid);m=master.loc[master.security_id.eq(sec)];assert len(m)==1 and m.currency.iloc[0]=='USD';ticker=m.ticker.iloc[0];local=[r for r in raw if r['ticker']==ticker and r['dimension']in('ARY','ARQ')]
 for periodmonth in range(2014*12,2021*12):
  d=endpoint(periodmonth);decision=clock(d);period=f'{d.year:04}{d.month:02}';packets={}
  for dim in ['ARY','ARQ']:
   eligible=[r for r in local if r['dimension']==dim and clock(r['date'])<=decision];records={}
   for r in eligible:
    mm=month(r['reportperiod'])
    if mm not in records or r['date']>records[mm]['date']:records[mm]=r
   packets[dim]=records
  for factor in C['source_ids']:
   branches={};why=[]
   for dim,records in packets.items():
    active=[mm for mm in records if mm+4<=periodmonth<=mm+18 and clock(endpoint(mm+4))<=decision];used=[];valid=False;end=None
    if active:
     mm=max(active);end=str(records[mm]['reportperiod']);count=mm-min(records)+1
     def read(field,lag=0):
      key=mm-lag
      if key not in records:raise Stop('CACHE_LAG_REPORT_MISSING')
      isflow=field in ('ebt','taxexp','revenue','cor')and dim=='ARQ';win=sorted(x for x in records if x<=key)[-4:]if isflow else[key]
      if isflow:
       labs=[records[x]['fiscalperiod']for x in win];idx=[4*int(l[:4])+int(l[-1])for l in labs];fyr=[((x%12+1)+3*(4-int(l[-1]))-1)%12+1 for x,l in zip(win,labs)]
       if len(win)!=4 or idx!=list(range(idx[-1]-3,idx[-1]+1))or len(set(fyr))!=1:raise Stop('CACHE_STRICT4Q_MISSING')
      vals=[]
      for x in win:
       r=records[x];q=quality[r['parquet_physical_ordinal']];code,domain=q[field],q['domain__'+field];used.append({'ordinal':r['parquet_physical_ordinal'],'field':field,'filing_date':str(r['date']),'reportperiod':str(r['reportperiod'])})
       if code>=4 or domain:raise Stop('FIELD_QUALITY_OR_DOMAIN')
       if r[field]is None:raise Stop('SOURCE_NULL')
       vals.append(F(r[field]))
      v=sum(vals,F(0))
      if field=='revenue'and v<0:raise Stop('NATIVE_NEGATIVE_SALE_ALTERNATIVE_UNBOUND')
      return v
     try:
      if factor.endswith('tax_pi'):
       tax=read('taxexp');pi=read('ebt');valid=pi>0
       if not valid:why.append('PI_NOT_POSITIVE')
      else:
       if count<=12:raise Stop('CACHE_COUNT_LE12')
       def avg(field):
        vals=[]
        for lag in (0,12):
         try:vals.append(read(field,lag))
         except Stop as e:
          if str(e)!='SOURCE_NULL':raise
        if not vals:raise Stop('SOURCE_BOTH_MEAN_NULL')
        return sum(vals,F(0))/len(vals)
       inv=avg('inventory');cogs=read('cor');rec=avg('receivables');sales=read('revenue');ap=avg('payables')
       valid=cogs!=0 and sales!=0 and 365*inv/cogs+365*rec/sales-365*ap/cogs>=0
       if not valid:why.append('ZERO_FLOW_OR_NEGATIVE_CYCLE')
     except Stop as e:why.append(str(e))
    else:why.append('NO_ACTIVE_AVAILABLE_CACHED_REPORT')
    branches[dim]={'valid':valid,'reportperiod':end,'used':used}
   a,q=branches['ARY'],branches['ARQ'];chosen=q if not a['valid']else q if q['valid']and q['reportperiod']>a['reportperiod']else a;passed=chosen['valid']
   checks.append({'source_id':factor,'security_id':sec,'period_id':period,'signal_available_at':decision.isoformat(),'finite_branch_predicate':passed,'reason_summary':sorted(set(why))})
   if passed:finite.append({'source_id':factor,'security_id':sec,'period_id':period,'signal_available_at':decision.isoformat(),'dimension':'ARQ'if chosen is q else'ARY','reportperiod':chosen['reportperiod'],'input_refs':chosen['used']})
first={}
for r in finite:first.setdefault((r['source_id'],r['security_id']),r)
peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;peak=peak if sys.platform=='darwin'else peak*1024
(P/'diagnostic_results.json').write_text(json.dumps({'status':'COMPLETE_CACHE_ONLY_PREDICATE_SCAN','candidate_checks':len(checks),'finite_predicate_hits':len(finite),'earliest_cases':list(first.values()),'checks':checks,'RSS_bytes':peak,'source_fact_reads':0,'source_quality_reads':0,'raw_factor_values_emitted':0,'historical_currency_actual_notcertified':True},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'COMPLETE','checks':len(checks),'finite_predicate_hits':len(finite),'earliest_cases':[{k:v for k,v in r.items()if k!='input_refs'}for r in first.values()],'RSS':peak},ensure_ascii=False))

"""Independent literal source model, cached raw rows and Fraction/NumPy oracle.
No production panel, calculator, operator or native kernel imports.
"""
import bisect,json,sys
from datetime import date,datetime
from decimal import Decimal,localcontext
from fractions import Fraction as F
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np,pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;C=json.loads((P/'batch_contract.json').read_text());raw=[r for r in pq.read_table(C['input_cache']['path']).to_pylist()if r['dimension']=='ARY'];q={r['parquet_physical_ordinal']:r for r in pq.read_table(C['quality_cache']['path']).to_pylist()}
for row in raw:
 for field in['date','reportperiod']:row[field]=str(row[field])
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);calendar=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=calendar.session_date.astype(str).tolist();closes=pd.to_datetime(calendar['close'],utc=True).tolist();clock=datetime.fromisoformat(C['decision_at']);fields=sorted({f for s in C['sources']for f in s['numeric_fields']})
def month(day):d=date.fromisoformat(str(day));return d.year*12+d.month-1
def after(day):return closes[bisect.bisect_right(days,str(day))].to_pydatetime()
def model(end):y,m=divmod(month(end)+6,12);return after(date(y,m+1,1))
def nonfinite(x):return isinstance(x,(float,np.floating))and not np.isfinite(x)
def div(a,b):
 if a is None or b is None:return None
 if nonfinite(a)or nonfinite(b)or b==0:
  with np.errstate(all='ignore'):return np.float64(a)/np.float64(b)
 return a/b

def sub(a,b):
 if a is None or b is None:return None
 if nonfinite(a)or nonfinite(b):
  with np.errstate(all='ignore'):return np.float64(a)-np.float64(b)
 return a-b
class HeldLiteral(Exception):pass
expected=[]
for native in C['fixed_native_ids']:
 security='SHARADAR:'+str(native);m=master.loc[master.security_id.eq(security)];assert len(m)==1 and m.currency.iloc[0]=='USD';local=[r for r in raw if r['ticker']==m.ticker.iloc[0]];observed={}
 for report in sorted({r['reportperiod']for r in local}):
  eligible=[r for r in local if r['reportperiod']==report and after(r['date'])<=clock]
  if not eligible:continue
  latest=max(r['date']for r in eligible);eligible=[r for r in eligible if r['date']==latest];assert len(eligible)==1;r=eligible[0]
  assert r['fiscalperiod'].endswith('-FY')and r['date']>=report
  for f in fields:assert q[r['parquet_physical_ordinal']][f]==0 and q[r['parquet_physical_ordinal']]['domain__'+f]==0 and r[f]is not None
  scoped=notices.loc[notices.permaticker.astype(str).eq(str(native))];assert not any(after(n.filing_date)<=clock and latest<str(n.filing_date)for n in scoped.itertuples())
  for public in range(month(report)+6,month(report)+18):observed[public]=r
 target=month('2020-12-01');observed={k:v for k,v in observed.items()if k<=target};assert target in observed
 for source in C['sources']:
  name=source['name'];filled={};provenance={};used=[];branches=[]
  fill_fields={'depr':['depamor','ppnenet'],'pchdepr':['ppnenet'],'pchquick':['assetsc','inventory','liabilitiesc'],'currat':[],'pchcurrat':[]}[name]
  for f in fields:
   previous=None;previous_ref=None
   for public,row in sorted(observed.items()):
    value=F(row[f])if row[f]is not None else None;ref=[row]
    if f in fill_fields and value is None and previous is not None and row['reportperiod']!=previous_ref['reportperiod']:value=previous;ref.append(previous_ref)
    if value is not None:previous=value;previous_ref=row
    filled[public,f]=value;provenance[public,f]=ref
  def read(f,at):
   if at not in observed:return None
   used.extend((r['parquet_physical_ordinal'],f,at)for r in provenance[at,f]);return filled[at,f]
  def level(at):
   a=read('assetsc',at)
   if a is None:
    vals=[read(f,at)for f in['cashneq','receivables','inventory']];a=None if any(v is None for v in vals)else sum(vals,F(0))
   b=read('liabilitiesc',at)
   if b is None:b=read('payables',at)
   value=div(a,b)
   return None if isinstance(value,(float,np.floating))and np.isnan(value)else value
  value=None;state='VALID_PROJECT_FINITE_BRANCH'
  try:
   if name=='depr':
    pp=read('ppnenet',target)
    if pp==0:value=None
    else:
     dp=read('depamor',target)
     if pp is None:
      if dp is None:value=None
      elif dp==0:value=F(0)
      else:raise HeldLiteral()
     else:value=div(dp,pp)
   elif name=='pchdepr':
    now=div(read('depamor',target),read('ppnenet',target));old=div(read('depamor',target-12),read('ppnenet',target-12));value=div(sub(now,old),old)
   elif name=='currat':value=level(target)
   elif name=='pchcurrat':
    now,old=level(target),level(target-12);value=div(sub(now,old),old)
    if value is None:value=F(0);branches.append('SOURCE_NULL_TO_ZERO')
   elif name=='pchquick':
    signals={};traces={}
    def quick(at):
     start=len(used);den=read('liabilitiesc',at);den=den if den is not None else F(0)
     if den==0:return None,list(used[start:])
     a,b=read('assetsc',at),read('inventory',at);return((a if a is not None else F(0))-(b if b is not None else F(0)))/den,list(used[start:])
    for public in observed:
     cur,trace=quick(public)
     if cur is None:signals[public]=None;traces[public]=trace;continue
     lag,oldtrace=quick(public-12);traces[public]=trace+oldtrace;signals[public]=None if lag is None or lag==0 else(cur-lag)/lag
    used=[];passes=[]
    for _ in range(10):
     before=dict(signals);patch={k:F(0)for k,v in before.items()if v is None and before.get(k-12)is None};passes.append(len(patch))
     for k,v in before.items():
      if v is None:traces[k]=traces[k]+traces.get(k-12,[])
     signals.update(patch)
     if not patch:break
    value=signals[target];used=traces[target];branches.append('PASSES:'+str(passes))
   else:raise AssertionError('unknownsource')
   if value is None:state='SOURCE_DEFINED_NULL'
   elif nonfinite(value):value=None;state='HELD_SOURCE_BRANCH'
  except HeldLiteral:state='HELD_SOURCE_BRANCH';branches.append('UNBOUND_LITERAL_AMOUNT_UNIT')
  byordinal={r['parquet_physical_ordinal']:r for r in raw};times=[]
  for ordinal,f,at in used:
   row=byordinal[ordinal];times.extend([after(row['date']),model(row['reportperiod'])])
  effective=max(times).isoformat()if times else None
  with localcontext()as ctx:ctx.prec=80;display=Decimal(value.numerator)/Decimal(value.denominator)if value is not None else None
  expected.append({'source_id':source['source_id'],'security_id':security,'period_id':'202012','expected':str(display)if display is not None else None,'exact_rational':str(value)if value is not None else None,'state':state,'effective_available_at':effective,'input_keys':used,'branches':branches})
actual={(r['source_id'],r['security_id']):r for r in json.loads((P/'raw_values.json').read_text())};ev={(r['source_id'],r['security_id']):r for r in json.loads((P/'calculation_evidence.json').read_text())};assert len(actual)==len(expected)==15
for e in expected:
 key=e['source_id'],e['security_id'];r=actual[key];v=Decimal(r['raw_value'])if r['raw_value']is not None else None;want=Decimal(e['expected'])if e['expected']is not None else None
 if want is None:assert v is None
 else:
  with localcontext()as ctx:ctx.prec=90;assert abs(v-want)<=max(Decimal(1),abs(want))*Decimal('1e-58')
 assert ev[key]['exact_rational']==e['exact_rational'];assert r['value_status']==e['state'],(key,r['value_status'],e['state']);assert r['latest_input_available_at']==e['effective_available_at']==ev[key]['effective_available_at'],(key,r['latest_input_available_at'],e['effective_available_at']);e['match']=True
(P/'independent_checks.json').write_text(json.dumps({'status':'PASS_15_PROJECT_KEYS_VALUE_STATE_AND_CLOCK','checks':15,'results':expected,'oracle':'independentlatestfilingselect/calendar+literalFraction/NumPyIEEE operations; no productionimports','source_fact_reads':0,'source_quality_reads':0,'originalPolars_run':False,'display_tolerance':'1e-58 relative plus exactFraction proof'},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':15}))

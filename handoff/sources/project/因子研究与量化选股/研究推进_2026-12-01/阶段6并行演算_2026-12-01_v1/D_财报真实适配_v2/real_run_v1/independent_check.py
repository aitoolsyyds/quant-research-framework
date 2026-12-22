"""Independent calendar-grid/vintage/Decimal-rational QA using only 60-row cache.
No adapter/oracle/native-kernel imports and no original source fact reads.
"""
import sys,json,calendar,bisect,hashlib
from pathlib import Path
from datetime import date,datetime,timezone
from decimal import Decimal,localcontext
from fractions import Fraction
import pandas as pd
import pyarrow.parquet as pq
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;RUN=P.parents[2];BOARD=RUN.parent
rows=pq.read_table(P/'selected_facts.parquet').to_pylist();requests=json.loads((P/'requests.json').read_text());outputs=json.loads((P/'raw_values.json').read_text());evidence=json.loads((P/'calculation_evidence.json').read_text());clock=datetime.fromisoformat('2021-01-04T21:00:00+00:00')
calendar_frame=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=calendar_frame.session_date.astype(str).tolist();closes=pd.to_datetime(calendar_frame['close'],utc=True).tolist()
master=pd.read_csv(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv',dtype=str,keep_default_na=False)
def month(d):
 d=date.fromisoformat(str(d));return d.year*12+d.month-1
def close_after(d):
 i=bisect.bisect_right(days,str(d));assert i<len(days);return closes[i].to_pydatetime()
def month_day(i,last=False):
 y,m=divmod(i,12);return date(y,m+1,calendar.monthrange(y,m+1)[1]if last else 1)
def vintage(local,dimension):
 out={}
 for end in sorted({x['reportperiod']for x in local if x['dimension']==dimension}):
  source=[x for x in local if x['dimension']==dimension and x['reportperiod']==end and close_after(x['date'])<=clock]
  if not source:out[month(end)]={'value':None,'reason':'not_available','end':str(end),'at':None};continue
  latest=max(x['date']for x in source);new=[x for x in source if x['date']==latest]
  if len(new)!=1:out[month(end)]={'value':None,'reason':'ambiguous_latest_vintage','end':str(end),'at':close_after(latest)};continue
  x=new[0];v=x['assets'];fiscal=x['fiscalperiod'];valid=(v is not None and v>=0 and ((dimension=='ARY'and fiscal.endswith('-FY'))or(dimension=='ARQ'and fiscal[-3:]in['-Q1','-Q2','-Q3','-Q4'])))
  out[month(end)]={'value':Fraction(v)if valid else None,'reason':'direct_native_at'if valid else'latest_invalid_no_fallback','end':str(end),'at':close_after(latest),'ordinal':x['parquet_physical_ordinal'],'filing':str(latest),'source_value':str(v)if v is not None else None}
 return out
checks=[];numeric=[];input_checks=[]
for req,out,ev in zip(requests,outputs,evidence):
 sid=req['source_id'];native=req['security_ids'][0];m=master.loc[master.security_id.eq(native)];assert len(m)==1;ticker=m.ticker.iloc[0];currency=m.currency.iloc[0];assert currency==json.loads(req['parameter_json'])['expected_currency']
 assert master.loc[master.ticker.eq(ticker),'security_id'].nunique()==1
 local=[x for x in rows if x['ticker']==ticker];target=month('2020-12-01');ary=vintage(local,'ARY');arq=vintage(local,'ARQ');used=[];trace={}
 if sid.startswith('OSAP'):
  grid={}
  for rm,entry in sorted(ary.items()):
   for public in range(rm+6,rm+18):grid[public]=(rm,entry)
  ca=grid.get(target);la=grid.get(target-12);trace={'current':ca,'lag':la}
  current=ca[1]['value']if ca else None;lag=la[1]['value']if la else None
  expected=(current-lag)/lag if current is not None and lag is not None and lag!=0 else None
  chosen=[x for x in [ca,la]if x]
 else:
  public_branches={};chosen=[]
  for dim,series in [('ARY',ary),('ARQ',arq)]:
   expanded={};periods=sorted(series);start=min(periods)if periods else None
   for i,rm in enumerate(periods):
    entry=series[rm];lag=series.get(rm-12,{}).get('value');count=rm-start+1;cur=entry['value']
    value=cur/lag-1 if cur is not None and lag is not None and lag>0 and count>12 else None
    end=min(rm+18,periods[i+1]+3)if i+1<len(periods)else rm+18
    for public in range(rm+4,end+1):expanded[public]={'value':value,'end':entry['end'],'entry':entry,'lag_entry':series.get(rm-12),'count':count,'rm':rm}
   branch=expanded.get(target);public_branches[dim]=branch
   if branch:chosen.extend([(branch['rm'],branch['entry'])]+([(branch['rm']-12,branch['lag_entry'])]if branch['lag_entry']else[]))
  a=public_branches['ARY'];q=public_branches['ARQ'];av=a['value']if a else None;qv=q['value']if q else None
  expected=qv if av is None or(qv is not None and q and a and q['end']>a['end'])else av;trace=public_branches
 # Independent exact-rational expectation; 60 significant-digit Decimal display
 # is the already accepted precision contract, no tuned float epsilon.
 with localcontext()as c:
  c.prec=60;display=Decimal(expected.numerator)/Decimal(expected.denominator)if expected is not None else None
 actual=Decimal(out['raw_value'])if out['raw_value']is not None else None
 assert actual==display,(sid,native,actual,display)
 for fact in ev['selected_facts']:
  ref=fact['source_ref'];source=[x for x in local if x['parquet_physical_ordinal']==ref['parquet_physical_ordinal']];assert len(source)==1;source=source[0]
  assert fact['security_id']==native and fact['currency']==currency and fact['reportperiod']==str(source['reportperiod'])
  assert datetime.fromisoformat(fact['available_at'])==close_after(source['date'])<=clock
  input_checks.append({'native':native,'source_id':sid,'ordinal':source['parquet_physical_ordinal'],'exact_native_time_and_source_ref':True})
 assert datetime.fromisoformat(out['signal_available_at'])==clock
 assert out['equivalence_claim']=='NATIVE_PROJECT_VARIANT'
 numeric.append({'source_id':sid,'security_id':native,'actual':str(actual)if actual is not None else None,'independent_expected_60digit':str(display)if display is not None else None,'exact_rational':str(expected)if expected is not None else None,'pass':True,'trace':trace})
checks={'status':'PASS_SIX_REAL_VALUES_INDEPENDENT_CALENDAR_AND_RATIONAL_QA','numeric_rows':len(numeric),'selected_fact_time_source_checks':len(input_checks),'results':numeric,'input_checks':input_checks,'method':'independent explicit month-grid expansion and bisect date-clock; latest source versions; literal growth rational arithmetic/60-digit Decimal, no imports of adapter/K/native kernel','source_body_reads':0,'cache_rows_read':len(rows),'author_equivalence':'NOT_CLAIMED','helper_and_historical_currency_fx':'UNTESTED_OUTSIDE_DIRECT_NATIVE_PROJECT'}
(P/'independent_numeric_checks.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps({'status':checks['status'],'numeric_rows':len(numeric),'fact_checks':len(input_checks)}))

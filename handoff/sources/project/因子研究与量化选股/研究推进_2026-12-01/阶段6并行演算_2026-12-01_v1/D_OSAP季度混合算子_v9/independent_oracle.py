"""Independent native-project quarter/date/annual model; no production imports."""
import bisect,json,sys
from pathlib import Path
from datetime import date,datetime
from fractions import Fraction as F
from decimal import Decimal,localcontext
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;C=json.loads((P/'batch_contract_v9_2.json').read_text());raw=[r for r in pq.read_table(C['input_cache']['path']).to_pylist()if r['dimension']in('ARY','ARQ')];q={r['parquet_physical_ordinal']:r for r in pq.read_table(C['quality_cache']['path']).to_pylist()}
for row in raw:
 for f in['date','reportperiod']:row[f]=str(row[f])
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);cal=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=cal.session_date.astype(str).tolist();closes=pd.to_datetime(cal['close'],utc=True).tolist();clock=datetime.fromisoformat(C['decision_at']);fields=sorted({f for s in C['sources']for f in s['numeric_fields']})
def mi(d):d=date.fromisoformat(str(d));return d.year*12+d.month-1
def after(d):return closes[bisect.bisect_right(days,str(d))].to_pydatetime()
def start(row):
 r,f=mi(row['reportperiod']),mi(row['date'])
 if row['dimension']=='ARY':return r+6
 return None if f-r>6 else max(r+3,f)
def model(row):y,m=divmod(start(row),12);return after(date(y,m+1,1))
class Problem(Exception):
 def __init__(self,state):self.state=state
expected=[]
for native in C['fixed_native_ids']:
 security='SHARADAR:'+str(native);m=master.loc[master.security_id.eq(security)];assert len(m)==1 and m.currency.iloc[0]=='USD';local=[r for r in raw if r['ticker']==m.ticker.iloc[0]];grids={}
 for dim in('ARY','ARQ'):
  grid={}
  for end in sorted({r['reportperiod']for r in local if r['dimension']==dim}):
   eligible=[r for r in local if r['dimension']==dim and r['reportperiod']==end and after(r['date'])<=clock]
   if not eligible:continue
   latest=max(r['date']for r in eligible);rows=[r for r in eligible if r['date']==latest];assert len(rows)==1;r=rows[0]
   assert r['fiscalperiod'].endswith('-FY')if dim=='ARY'else r['fiscalperiod'][-2:]in('Q1','Q2','Q3','Q4')
   scoped=notices.loc[notices.permaticker.astype(str).eq(str(native))];assert not any(after(n.filing_date)<=clock and latest<str(n.filing_date)for n in scoped.itertuples())
   beginning=start(r)
   if beginning is None:continue
   for public in range(beginning,beginning+(12 if dim=='ARY'else 3)):grid[public]=r
  grids[dim]=grid
 target=mi('2020-12-01')
 for source in C['sources']:
  name=source['name'];used=[];prepared={};state='VALID_PROJECT_VARIANT';value=None
  fill_fields=['assets','revenue','cor']if name=='GPlag_q'else['rnd','revenue']if name=='rd_sale_q'else[]
  for field in fields:
   last=None;lastrow=None;barrier=False
   for public,row in sorted(grids['ARQ'].items()):
    if public>target:continue
    quality=q[row['parquet_physical_ordinal']];bad=quality[field]>=4 or quality['domain__'+field]!=0;val=None if row[field]is None else F(row[field]);refs=[row]
    if bad:prepared[public,field]=('REJECTED_FIELD_INPUT',None,refs);barrier=True;last=None;continue
    if val is None and field in fill_fields:
     if barrier:prepared[public,field]=('REJECTED_FIELD_INPUT',None,refs);continue
     if last is not None and lastrow['reportperiod']!=row['reportperiod']:val=last;refs.append(lastrow)
    if row[field]is not None:last=F(row[field]);lastrow=row;barrier=False
    prepared[public,field]=('OK',val,refs)
  def read(field,lag=0,dim='ARQ',zero=False):
   public=target-lag
   if public not in grids[dim]:return F(0)if zero else None
   row=grids[dim][public]
   if dim=='ARQ':status,val,refs=prepared[public,field]
   else:
    quality=q[row['parquet_physical_ordinal']];status='REJECTED_FIELD_INPUT'if quality[field]>=4 or quality['domain__'+field]else'OK';val=F(row[field])if row[field]is not None else None;refs=[row]
   used.extend((r,field,public)for r in refs)
   if status!='OK':raise Problem(status)
   return F(0)if val is None and zero else val
  def total(values):return None if any(v is None for v in values)else sum(values,F(0))
  def delta(a,b):return None if a is None or b is None else a-b
  def neg(a):return None if a is None else-a
  def divide(a,b,zero_null=False,nan_dropped=False):
   if a is None or b is None:raise Problem('SOURCE_DEFINED_NULL')
   if b==0:raise Problem('SOURCE_DEFINED_NULL'if zero_null or(nan_dropped and a==0)else'HELD_SOURCE_BRANCH')
   return a/b
  try:
   if name not in('GPlag_q','rd_sale_q')and target not in grids['ARQ']:raise Problem('MISSING_CACHE_MODEL_DEPENDENCY')
   if name=='ChTax':
    if target not in grids['ARY']:raise Problem('MISSING_CACHE_MODEL_DEPENDENCY')
    used.append((grids['ARY'][target],'ROW_MEMBERSHIP_ONLY',target))
   if name=='GPlag_q':
    den=read('assets',3)
    if den is None or den==0:raise Problem('SOURCE_DEFINED_NULL')
    value=divide(delta(read('revenue'),read('cor')),den)
   elif name=='OPLeverage_q':value=divide(total([read('sgna',zero=True),read('cor')]),read('assets'),nan_dropped=True)
   elif name=='OperProfRDLagAT_q':value=divide(total([read('revenue'),neg(read('cor')),neg(read('sgna')),read('rnd',zero=True)]),read('assets',3))
   elif name=='CapTurnover_q':value=divide(read('revenue'),read('assets',3),nan_dropped=True)
   elif name=='sgr_q':value=divide(read('revenue'),read('revenue',12),True)-1
   elif name=='AssetGrowth_q':a,b=read('assets'),read('assets',12);value=divide(delta(a,b),b)
   elif name=='rd_sale_q':
    value=divide(read('rnd',12),read('revenue',12),nan_dropped=True)
    if value==0:value=None;raise Problem('SOURCE_DEFINED_NULL')
   elif name=='ChTax':value=divide(delta(read('taxexp'),read('taxexp',12)),read('assets',12,dim='ARY'))
   else:raise AssertionError('unregisteredID')
  except Problem as e:state=e.state
  times=[time for r,field,public in used for time in[after(r['date']),model(r)]];effective=max(times).isoformat()if times else None
  if value is not None and effective and datetime.fromisoformat(effective)>clock:value=None;state='REJECTED_FUTURE_INPUT'
  with localcontext()as ctx:ctx.prec=80;display=Decimal(value.numerator)/Decimal(value.denominator)if value is not None else None
  expected.append({'source_id':source['source_id'],'security_id':security,'expected':str(display)if display is not None else None,'exact_rational':str(value)if value is not None else None,'state':state,'effective_available_at':effective,'input_keys':[(r['parquet_physical_ordinal'],field,public)for r,field,public in used]})
actual={(r['source_id'],r['security_id']):r for r in json.loads((P/'raw_values.json').read_text())};ev={(r['source_id'],r['security_id']):r for r in json.loads((P/'calculation_evidence.json').read_text())};assert len(actual)==len(expected)==24
for e in expected:
 key=e['source_id'],e['security_id'];r=actual[key];want=Decimal(e['expected'])if e['expected']is not None else None;got=Decimal(r['raw_value'])if r['raw_value']is not None else None
 if want is None:assert got is None
 else:
  with localcontext()as ctx:ctx.prec=90;assert abs(got-want)<=max(Decimal(1),abs(want))*Decimal('1e-58')
 assert ev[key]['exact_rational']==e['exact_rational'],key;assert r['value_status']==e['state'],(key,r['value_status'],e['state']);assert r['latest_input_available_at']==ev[key]['effective_available_at']==e['effective_available_at'],(key,r['latest_input_available_at'],e['effective_available_at']);e['match']=True
(P/'independent_checks.json').write_text(json.dumps({'status':'PASS_24_NATIVE_PROJECT_VALUES_STATES_COMBINED_CLOCKS','checks':24,'results':expected,'source_fact_reads':0,'source_quality_reads':0,'original_rdq_clock_equivalence':False,'method':'independentrawcache selector, projectproxyquartermonthgrid, Fractionliteral8formulas, annualmembershipclock included; no productionimports'},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':24}))

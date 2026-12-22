"""Independent cached-row selection, monthly grid and literal seven formulas.
No producer/context/operators/native-kernel imports.
"""
import bisect,json,sys
from pathlib import Path
from datetime import date,datetime
from decimal import Decimal,localcontext
from fractions import Fraction as F
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent
contract=json.loads((P/'batch_contract.json').read_text());records=[r for r in pq.read_table(contract['input_cache']['path']).to_pylist()if r['dimension']=='ARY'];qualities={r['parquet_physical_ordinal']:r for r in pq.read_table(contract['quality_cache']['path']).to_pylist()}
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);cal=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=cal.session_date.astype(str).tolist();closes=pd.to_datetime(cal['close'],utc=True).tolist();clock=datetime.fromisoformat(contract['decision_at'])
def month(d):d=date.fromisoformat(str(d));return d.year*12+d.month-1
def after(d):return closes[bisect.bisect_right(days,str(d))].to_pydatetime()
class Missing(Exception):pass
class Held(Exception):pass
class Null(Exception):pass
expected=[]
for identifier in contract['fixed_native_ids']:
 security='SHARADAR:'+str(identifier);m=master.loc[master.security_id.eq(security)];assert len(m)==1;ticker=m.ticker.iloc[0];local=[r for r in records if r['ticker']==ticker];grid={}
 for report in sorted({r['reportperiod']for r in local}):
  rows=[r for r in local if r['reportperiod']==report and after(r['date'])<=clock]
  if not rows:continue
  latest=max(r['date']for r in rows);rows=[r for r in rows if r['date']==latest];assert len(rows)==1;r=rows[0];assert r['fiscalperiod'].endswith('-FY')and r['date']>=report
  assert all(v==0 for k,v in qualities[r['parquet_physical_ordinal']].items()if k!='parquet_physical_ordinal')
  scoped=notices.loc[notices.permaticker.astype(str).eq(str(identifier))];assert not any(after(n.filing_date)<=clock and str(latest)<str(n.filing_date)for n in scoped.itertuples())
  for t in range(month(report)+6,month(report)+18):grid[t]=r
 target=month('2020-12-01')
 for source in contract['sources']:
  name=source['name'];used=[];branch='DIRECT'
  def get(field,lag=0,zero_if_null=False):
   if target-lag not in grid:raise Missing()
   r=grid[target-lag];used.append([r['parquet_physical_ordinal'],field,lag]);v=r[field]
   if v is None:
    if zero_if_null:return F(0)
    raise Missing()
   return F(v)
  value=None;status='VALID_PROJECT_FINITE_BRANCH'
  try:
   if name=='ChNCOA':
    n0=get('assets')-get('assetsc')-get('investmentsnc',zero_if_null=True);n1=get('assets',12)-get('assetsc',12)-get('investmentsnc',12,True);d=get('assets',12)
    if d==0:raise Held()
    value=(n0-n1)/d
   elif name=='pchsaleinv':
    s0=get('revenue');s1=get('revenue',12);i0=get('inventory');i1=get('inventory',12)
    if i0==0 or i1==0 or s1==0:raise Null()
    value=((s0/i0)-(s1/i1))/(s1/i1)
   elif name=='pchgm_pchsale':
    s0=get('revenue');s1=get('revenue',12);g0=s0-get('cor');g1=s1-get('cor',12)
    if s1==0 or g1==0:raise Held()
    value=(g0-g1)/g1-(s0-s1)/s1
   else:
    def pair(lag):
     sale=get('revenue',lag)
     if name=='GrGMToGrSales':return sale-get('cor',lag),sale
     field={'GrSaleToGrInv':'inventory','GrSaleToGrReceivables':'receivables','GrSaleToGrOverhead':'sgna'}[name]
     return sale,get(field,lag)
    def expression(average):
     a,b=pair(0);la,lb=pair(12)
     if average:aa,bb=pair(24);la=(la+aa)/2;lb=(lb+bb)/2
     if name=='GrGMToGrSales':
      if abs(la)<=F(1,10**12)or abs(lb)<=F(1,10**12):raise Null()
     elif la==0 or lb==0:
      if name=='GrSaleToGrReceivables':raise Held()
      raise Null()
     return (a-la)/la-(b-lb)/lb
    try:value=expression(True);branch='PRIMARY_12_24_AVERAGE'
    except(Missing,Null):value=expression(False);branch='FALLBACK_12'
  except Held:status='HELD_SOURCE_BRANCH'
  except(Missing,Null):status='MISSING_SOURCE_OR_CACHE_DEPENDENCY'
  with localcontext()as c:c.prec=60;display=Decimal(value.numerator)/Decimal(value.denominator)if value is not None else None
  expected.append({'source_id':source['source_id'],'security_id':security,'period_id':'202012','value':str(display)if display is not None else None,'status':status,'branch':branch,'exact_rational':str(value)if value is not None else None,'input_keys':used})
actual=json.loads((P/'raw_values_v4_1.json').read_text());a={(r['source_id'],r['security_id']):r for r in actual};assert len(a)==len(expected)==21
for e in expected:
 r=a[e['source_id'],e['security_id']];assert r['raw_value']==e['value'],(e,r['raw_value']);assert r['value_status']==e['status'],(e,r['value_status']);e['match']=True
out={'status':'PASS_INDEPENDENT_21_KEYS','checks':21,'source_fact_reads':0,'quality_source_reads':0,'method':'independent latest-filing selector, explicitcalendar expansion, literalFraction formulas; no producerimports','results':expected}
(P/'independent_checks.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':out['status'],'checks':21}))

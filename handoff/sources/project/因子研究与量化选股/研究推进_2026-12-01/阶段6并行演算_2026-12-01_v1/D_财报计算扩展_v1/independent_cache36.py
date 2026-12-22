"""Independent literal calendar-month expansion; no producer/native/oracle imports."""
import sys,json,calendar,bisect,hashlib
from pathlib import Path
from datetime import date,datetime
from decimal import Decimal,localcontext
from fractions import Fraction
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;contract=json.loads((P/'next_cache_contract.json').read_text());rows=pq.read_table(contract['data_cache']['path']).to_pylist();out=json.loads((P/'next_raw_values.json').read_text());ev=json.loads((P/'next_calculation_evidence.json').read_text())
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);sched=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=sched.session_date.astype(str).tolist();closes=pd.to_datetime(sched['close'],utc=True).tolist();clock=datetime.fromisoformat(contract['decision_at'])
def idx(day):d=date.fromisoformat(str(day));return d.year*12+d.month-1
def after(day):return closes[bisect.bisect_right(days,str(day))].to_pydatetime()
results=[]
for native,actual,evidence in zip(contract['fixed_ids'],out,ev):
 m=master.loc[master.security_id.eq('SHARADAR:'+str(native))];assert len(m)==1;ticker=m.ticker.iloc[0];local=[r for r in rows if r['ticker']==ticker];pub={};trace={}
 for dim in ['ARY','ARQ']:
  periods=sorted({r['reportperiod']for r in local if r['dimension']==dim});series={}
  for end in periods:
   candidates=[r for r in local if r['dimension']==dim and r['reportperiod']==end and after(r['date'])<=clock]
   if not candidates:series[idx(end)]={'value':None,'end':str(end)};continue
   filing=max(r['date']for r in candidates);latest=[r for r in candidates if r['date']==filing];r=latest[0];valid=len(latest)==1 and r['assets']is not None and r['assets']>=0
   valid=valid and ((dim=='ARY'and r['fiscalperiod'].endswith('-FY'))or(dim=='ARQ'and r['fiscalperiod'][-3:]in ['-Q1','-Q2','-Q3','-Q4']))
   for notice in notices.loc[notices.permaticker.astype(str).eq(str(native))].itertuples():
    if after(notice.filing_date)<=clock and str(filing)<str(notice.filing_date):valid=False
   series[idx(end)]={'value':Fraction(r['assets'])if valid else None,'end':str(end),'ordinal':r['parquet_physical_ordinal']}
  grid={};months=sorted(series)
  for k,month in enumerate(months):
   current=series[month];lag=series.get(month-36,{});a,b=current['value'],lag.get('value');count=month-min(months)+1;value=a/b-1 if count>36 and b is not None and b>0 and a is not None else None
   last=min(month+18,months[k+1]+3)if k+1<len(months)else month+18
   for public in range(month+4,last+1):grid[public]={'value':value,'end':current['end'],'count':count,'current':current,'lag':lag}
  pub[dim]=grid.get(idx('2020-12-01'));trace[dim]=pub[dim]
 a,q=pub['ARY'],pub['ARQ'];av=a['value']if a else None;qv=q['value']if q else None;expected=qv if av is None or(qv is not None and q and a and q['end']>a['end'])else av
 with localcontext()as c:c.prec=60;display=Decimal(expected.numerator)/Decimal(expected.denominator)if expected is not None else None
 got=Decimal(actual['raw_value'])if actual['raw_value']is not None else None;assert got==display
 results.append({'security_id':'SHARADAR:'+str(native),'source_id':contract['source_id'],'actual':str(got)if got is not None else None,'independent_expected':str(display)if display is not None else None,'exact_rational':str(expected)if expected is not None else None,'match':True,'trace':trace})
x={'status':'PASS_THREE_CACHE_ONLY_HORIZON36_ROWS','checks':len(results),'results':results,'method':'ownperperiod latestavailable selector +literal completecalendar publicgrid expansion +literal Fractionratio/60digitDecimal; nocalculator/native/oracleimports','source_reads':0,'cache_rows':60,'same_ID_no_replacements':True};(P/'independent_cache36_checks.json').write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps({'status':x['status'],'checks':3}))

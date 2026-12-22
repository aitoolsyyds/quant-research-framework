"""Independent cached raw balances, dates, literal expressions and annual/quarter merge.
No producer, operator, context or financial-kernel imports.
"""
import bisect,calendar,json,sys
from datetime import date,datetime
from decimal import Decimal,localcontext
from fractions import Fraction as F
from pathlib import Path
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;C=json.loads((P/'batch_contract.json').read_text());raw=[r for r in pq.read_table(C['input_cache']['path']).to_pylist()if r['dimension']in('ARY','ARQ')];q={r['parquet_physical_ordinal']:r for r in pq.read_table(C['quality_cache']['path']).to_pylist()}
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);schedule=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=schedule.session_date.astype(str).tolist();closes=pd.to_datetime(schedule['close'],utc=True).tolist();clock=datetime.fromisoformat(C['decision_at'])
for row in raw:
 for column in ['date','reportperiod']:row[column]=str(row[column])
def month(day):d=date.fromisoformat(str(day));return d.year*12+d.month-1
def after(day):return closes[bisect.bisect_right(days,str(day))].to_pydatetime()
def model(mm):y,m=divmod(mm,12);return after(date(y,m+1,calendar.monthrange(y,m+1)[1]))
def decimal80(v):
 if v is None:return None
 with localcontext()as ctx:ctx.prec=80;return Decimal(v.numerator)/Decimal(v.denominator)
class Stop(Exception):
 def __init__(self,status):self.status=status
expected=[];expected_branches=[]
for identifier in C['fixed_native_ids']:
 security='SHARADAR:'+str(identifier);m=master.loc[master.security_id.eq(security)];assert len(m)==1;assert m.currency.iloc[0]=='USD';ticker=m.ticker.iloc[0];local=[r for r in raw if r['ticker']==ticker];packet={}
 for dim in('ARY','ARQ'):
  candidates=[r for r in local if r['dimension']==dim];bydate={};catalog={month(r['reportperiod']):r['reportperiod']for r in candidates};assert len(catalog)==len({r['reportperiod']for r in candidates})
  for report in catalog.values():
   eligible=[r for r in candidates if r['reportperiod']==report and after(r['date'])<=clock]
   if not eligible:continue
   latest=max(r['date']for r in eligible);eligible=[r for r in eligible if r['date']==latest];assert len(eligible)==1;r=eligible[0]
   assert r['fiscalperiod'].endswith('-FY')if dim=='ARY'else r['fiscalperiod'][-2:]in('Q1','Q2','Q3','Q4')
   assert r['date']>=report
   scoped=notices.loc[notices.permaticker.astype(str).eq(str(identifier))];assert not any(after(n.filing_date)<=clock and str(latest)<str(n.filing_date)for n in scoped.itertuples())
   bydate[month(report)]=r
  packet[dim]=(catalog,bydate)
 for source in C['sources']:
  name=source['name'];branches={};allclocks=[]
  for dim in('ARY','ARQ'):
   catalog,bydate=packet[dim];active=[mm for mm in catalog if mm+4<=month('2020-12-01')<=mm+18];value=None;status='VALID_PROJECT_DIRECT_BRANCH';used=[];report=None;count=None
   if not active:status='MISSING_CACHE_DEPENDENCY'
   else:
    mm=max(active);report=catalog[mm];count=mm-min(catalog)+1;allclocks.append(model(mm+4))
    def read(field,lag=0,helper=False):
     reportmonth=mm-lag
     if reportmonth not in bydate:raise Stop('MISSING_CACHE_DEPENDENCY')
     isflow=field in {'cor','revenue','gp','ebit','ebitda','ebt','intexp','rnd','taxexp'} and dim=='ARQ'and not source['single_quarter']
     months=sorted(m for m in bydate if m<=reportmonth)[-4:]if isflow else[reportmonth]
     vals=[]
     for m in months:
      row=bydate[m];quality=q[row['parquet_physical_ordinal']];code,domain=quality[field],quality['domain__'+field];used.append([row['parquet_physical_ordinal'],field,lag]);allclocks.append(after(row['date']))
      if code>=4 or domain:raise Stop('REJECTED_INPUT')
      vals.append(row[field])
     if isflow:
      labels=[bydate[m]['fiscalperiod']for m in months];indexes=[4*int(t[:4])+int(t[-1])for t in labels];fyrs=[((m%12+1)+3*(4-int(label[-1]))-1)%12+1 for m,label in zip(months,labels)]
      if len(months)!=4 or indexes!=list(range(indexes[-1]-3,indexes[-1]+1))or len(set(fyrs))!=1:raise Stop('MISSING_CACHE_DEPENDENCY')
     if any(v is None for v in vals):
      if isflow and bydate[reportmonth]['fiscalperiod'].endswith('Q4'):raise Stop('HELD_HELPER_BRANCH')
      raise Stop('HELD_HELPER_BRANCH'if helper or field in {'ebit','ebitda','ebt'}else'SOURCE_DEFINED_NULL')
     v=sum((F(x)for x in vals),F(0))
     if field=='assets'and helper and v<0:raise Stop('HELD_HELPER_BRANCH')
     if field=='revenue'and v<0 and not source['single_quarter']:raise Stop('HELD_HELPER_BRANCH')
     return v
    try:
     if name=='saleq_gr1'and dim=='ARY':raise Stop('SOURCE_DEFINED_NULL')
     if count<=12:raise Stop('MISSING_CACHE_DEPENDENCY')
     def avg(field,helper=False):
      values=[]
      for shift in (0,12):
       try:values.append(read(field,shift,helper=helper))
       except Stop as exc:
        if exc.status!='SOURCE_DEFINED_NULL':raise
        values.append(None)
      present=[v for v in values if v is not None]
      if not present:raise Stop('SOURCE_DEFINED_NULL')
      return sum(present,F(0))/len(present)
     def div(a,b):
      if b==0:raise Stop('SOURCE_DEFINED_NULL')
      return a/b
     def day(stock,flow):return div(365*avg(stock),read(flow))
     if name=='saleq_gr1':
      current=read('revenue');old=read('revenue',12)
      if old<=0:raise Stop('SOURCE_DEFINED_NULL')
      value=current/old-1
     elif name=='at_turnover':value=div(read('revenue'),avg('assets',helper=True))
     elif name=='inv_turnover':value=div(read('cor'),avg('inventory'))
     elif name=='rec_turnover':value=div(read('revenue'),avg('receivables'))
     elif name=='ap_turnover':value=div(read('cor')+read('inventory')-read('inventory',12),avg('payables'))
     elif name=='inv_days':value=day('inventory','cor')
     elif name=='rec_days':value=day('receivables','revenue')
     elif name=='ap_days':value=day('payables','cor')
     elif name=='cash_conversion':
      value=day('inventory','cor')+day('receivables','revenue')-day('payables','cor')
      if value<0:raise Stop('SOURCE_DEFINED_NULL')
     else:raise AssertionError(name)
    except Stop as e:status=e.status;value=None
   branch={'source_id':source['source_id'],'security_id':security,'dimension':dim,'value':value,'status':status,'reportperiod':report,'calendar_count':count,'input_keys':used};branches[dim]=branch;expected_branches.append(branch)
  annual,quarter=branches['ARY'],branches['ARQ']
  chosen=quarter if annual['value']is None else quarter if quarter['value']is not None and quarter['reportperiod']>annual['reportperiod']else annual
  value=chosen['value'];state='VALID_PROJECT_VARIANT'if value is not None else chosen['status'];effective=max(allclocks)if allclocks else None
  if value is not None and effective and effective>clock:value=None;state='REJECTED_FUTURE_INPUT'
  expected.append({'source_id':source['source_id'],'security_id':security,'value':value,'state':state,'merged_dimension':chosen['dimension'],'effective_available_at':effective.isoformat()if effective else None})
actual=json.loads((P/'raw_values.json').read_text());actual={(r['source_id'],r['security_id']):r for r in actual};evidence={(r['source_id'],r['security_id']):r for r in json.loads((P/'calculation_evidence.json').read_text())};branch_actual={(r['source_id'],r['security_id'],r['dimension']):r for r in json.loads((P/'branch_values.json').read_text())};assert len(actual)==len(expected)==27 and len(branch_actual)==len(expected_branches)==54
checks=[];branch_checks=[]
for e in expected_branches:
 r=branch_actual[e['source_id'],e['security_id'],e['dimension']];assert r['exact_rational']==(str(e['value'])if e['value']is not None else None);assert r['state']==e['status'] and r['reportperiod']==e['reportperiod']and r['calendar_count']==e['calendar_count'];branch_checks.append({**e,'value':str(e['value'])if e['value']is not None else None,'match':True})
for e in expected:
 key=e['source_id'],e['security_id'];r=actual[key];ev=evidence[key];want=decimal80(e['value']);got=Decimal(r['raw_value'])if r['raw_value']is not None else None
 if want is None:assert got is None
 else:
  assert got is not None
  with localcontext()as ctx:ctx.prec=90;assert abs(got-want)<=max(Decimal(1),abs(want))*Decimal('1e-58')
 assert ev['exact_rational']==(str(e['value'])if e['value']is not None else None);assert r['value_status']==e['state'];assert ev['merged_dimension']==e['merged_dimension'];assert r['latest_input_available_at']==e['effective_available_at']==ev['effective_available_at']
 checks.append({**e,'value':str(want)if want is not None else None,'exact_rational':str(e['value'])if e['value']is not None else None,'match':True})
(P/'independent_checks.json').write_text(json.dumps({'status':'PASS_27_MERGED_54_BRANCH_KEYS','merged_checks':checks,'branch_checks':branch_checks,'source_fact_reads':0,'source_quality_reads':0,'oracle':'literalFraction plus80digitDecimal; independent cachedrow selector, monthcalendar andclocks; no productionimports','display_tolerance':'relative1e-58 max(1,absvalue), exactFraction equality also required','author_equivalence':False},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','merged':27,'branches':54}))

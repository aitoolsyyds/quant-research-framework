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
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;C=json.loads((P/'batch_contract.json').read_text());
# Independent selector/math below; reuse only authorization boundary before payload.
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
from signed_role_delta import SignedRoleDelta
import hashlib
approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'
SignedRoleDelta(C,Stage5Reader(),{'path':str(approval),'sha256':hashlib.sha256(approval.read_bytes()).hexdigest()}).preflight()
raw=[r for r in pq.read_table(C['input_cache']['path']).to_pylist()if r['dimension']in('ARY','ARQ')];q={r['parquet_physical_ordinal']:r for r in pq.read_table(C['quality_cache']['path']).to_pylist()}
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
     isflow=field in {'cor','revenue','gp','ebit','ebitda','ebt','intexp','rnd','taxexp','opex'} and dim=='ARQ'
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
     if field=='revenue'and v<0:raise Stop('HELD_HELPER_BRANCH')
     return v
    try:
     def rd(lag=0):
      try:return read('rnd',lag)
      except Stop as e:
       if e.status=='SOURCE_DEFINED_NULL':return F(0)
       raise
     def total(lag=0):return read('cor',lag)+read('opex',lag)
     def ope(lag=0):return read('ebitda',lag)-read('intexp',lag)
     if name in ('op_at','op_atl1'):
      lag=12 if name=='op_atl1'else 0
      if lag and count<=lag:raise Stop('MISSING_CACHE_DEPENDENCY')
      den=read('assets',lag,helper=True)
      if den<=0:raise Stop('SOURCE_DEFINED_NULL')
      value=(read('ebitda')+rd())/den
     elif name=='opex_at':
      num=total();den=read('assets',helper=True)
      if den==0:raise Stop('SOURCE_DEFINED_NULL')
      value=num/den
     elif name in ('opex_gr1','opex_gr3'):
      h=36 if name.endswith('3')else 12
      if count<=h:raise Stop('MISSING_CACHE_DEPENDENCY')
      old=total(h)
      if old<=0:raise Stop('SOURCE_DEFINED_NULL')
      value=total()/old-1
     elif name in ('ope_gr1a','ope_gr3a'):
      h=36 if name=='ope_gr3a'else 12
      if count<=h:raise Stop('MISSING_CACHE_DEPENDENCY')
      num=ope()-ope(h);den=read('assets',helper=True)
      if den<=0:raise Stop('SOURCE_DEFINED_NULL')
      value=num/den
     else:raise ValueError(name)
    except Stop as e:status=e.status
   branch={'source_id':source['source_id'],'security_id':security,'dimension':dim,'value':value,'status':status,'reportperiod':report,'calendar_count':count,'input_keys':used};branches[dim]=branch;expected_branches.append(branch)
  annual,quarter=branches['ARY'],branches['ARQ']
  chosen=quarter if annual['value']is None else quarter if quarter['value']is not None and quarter['reportperiod']>annual['reportperiod']else annual
  value=chosen['value'];state='VALID_PROJECT_VARIANT'if value is not None else chosen['status'];effective=max(allclocks)if allclocks else None
  if value is not None and effective and effective>clock:value=None;state='REJECTED_FUTURE_INPUT'
  expected.append({'source_id':source['source_id'],'security_id':security,'value':value,'state':state,'merged_dimension':chosen['dimension'],'effective_available_at':effective.isoformat()if effective else None})
actual=json.loads((P/'raw_values.json').read_text());actual={(r['source_id'],r['security_id']):r for r in actual};evidence={(r['source_id'],r['security_id']):r for r in json.loads((P/'calculation_evidence.json').read_text())};branch_actual={(r['source_id'],r['security_id'],r['dimension']):r for r in json.loads((P/'branch_values.json').read_text())};assert len(actual)==len(expected)==21 and len(branch_actual)==len(expected_branches)==42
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
(P/'independent_checks.json').write_text(json.dumps({'status':'PASS_21_MERGED_42_BRANCH_KEYS','merged_checks':checks,'branch_checks':branch_checks,'source_fact_reads':0,'source_quality_reads':0,'oracle':'literalFraction plus80digitDecimal; independent cachedrow selector, monthcalendar andclocks; no productionimports','display_tolerance':'relative1e-58 max(1,absvalue), exactFraction equality also required','author_equivalence':False},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','merged':21,'branches':42}))

"""Small cohort operators; no I/O. Exact scopes and policy are external frozen receipts."""
import calendar,collections,importlib.util,sys
from datetime import date
from decimal import Decimal as D,localcontext,ROUND_HALF_EVEN
from fractions import Fraction as F
from pathlib import Path
import numpy as np,pandas as pd
P=Path(__file__).resolve().parent;POLICY=P.parent/'D_收入研发实现数值合同_v23/rd_numeric_policy.py'
spec=importlib.util.spec_from_file_location('D24_ADOPTED_RD23',POLICY);rd=importlib.util.module_from_spec(spec);spec.loader.exec_module(rd)
def month(d):d=date.fromisoformat(str(d));return d.year*12+d.month-1
def period(m):y,mo=divmod(m,12);return '%04d%02d'%(y,mo+1)
def date_end(m):y,mo=divmod(m,12);return '%04d-%02d-%02d'%(y,mo+1,calendar.monthrange(y,mo+1)[1])
def numerical_context():
 import decimal
 decimal.getcontext().prec=80;decimal.getcontext().rounding=ROUND_HALF_EVEN
 assert decimal.getcontext().prec==80 and decimal.getcontext().rounding==ROUND_HALF_EVEN
 assert rd.PRECISION==80 and rd.DISPERSION_SQUARED_MIN==D('1e-16')
def wide(records):
 by=collections.defaultdict(dict)
 for r in records:by[r['reportperiod']][r['field']]=r
 out=[]
 for report,cells in by.items():
  first=next(iter(cells.values()));out.append({'security_id':first['security_id'],'reportperiod':report,'fiscalperiod':first['fiscalperiod'],'dimension':'ARY','cells':cells})
 return out

def structure(row):
 try:
  if not row['fiscalperiod'].endswith('-FY'):return 'HELD_INVALID_FISCAL_LABEL'
  date.fromisoformat(row['reportperiod'])
 except (ValueError,TypeError):return 'HELD_INVALID_REPORTPERIOD'
 for c in row['cells'].values():
  if c['assumed_available_at']is None:return 'HELD_SOURCE_TIMING_UNRESOLVED'
  s=c['status']
  if s not in('valid_native_fact','missing_source','dependent_nonreliance_scope_review')and not s.startswith(('rejected_field_quality_','rejected_field_domain_')):return 'HELD_INPUT_CONTEXT_'+s
 return 'VALID_CARRIER'
def carrier(rows,m):
 active=[]
 for r in rows:
  try:month(r['reportperiod'])
  except (ValueError,TypeError):return None,'HELD_UNRESOLVED_REPORT_KEY'
 for r in rows:
  try:b=month(r['reportperiod'])+6
  except (ValueError,TypeError):continue
  if b<=m<=b+11:active.append(r)
 if not active:return None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'
 r=max(active,key=lambda r:r['reportperiod']);return r,structure(r)
def cell_value(row,f):
 c=row['cells'].get(f)
 if c is None:return None,'HELD_UNBOUND_FIELD_'+f
 if c['status']=='missing_source':return None,'SOURCE_NULL_'+f
 if c['status']!='valid_native_fact':return None,'HELD_INPUT_'+c['status']+':'+f
 return D(c['value']),'VALID'
def refs(row,fields):
 if row is None:return []
 out=[]
 for f in fields:
  if f not in row['cells']:continue
  c=row['cells'][f];out.append({'field':f,'ordinal':c['source_ref']['parquet_physical_ordinal'],'part':c['source_ref']['cache_source_part_index'],'filing_date':c['filing_date'],'native_assumed_at':c['assumed_available_at'],'status':c['status'],'quality_enum':c['quality_enum'],'domain':c['quality_domain']})
 return out

def rank_cohort(current,lag,pool):
 out={};valid=[]
 for sid in sorted(pool,key=lambda s:int(s.split(':')[1])):
  now,old=current.get(sid),lag.get(sid);r={'security_id':sid,'rank':None,'ratio':None,'state':'SOURCE_NULL','reason':'MISSING_CALENDAR_CARRIER','input_cells':[]}
  if now is not None or old is not None:
   nr,ns=now if now is not None else(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17');pr,ps=old if old is not None else(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17');r['input_cells']=refs(nr,['revenueusd'])+refs(pr,['revenueusd'])
   if ns!='VALID_CARRIER'or ps!='VALID_CARRIER':
    reasons=[x for x in [ns,ps]if x!='VALID_CARRIER'];held=next((x for x in reasons if not x.startswith('SOURCE_NULL')),None);r.update(state='HELD'if held else'SOURCE_NULL',reason=held or reasons[0])
   else:
    n,nn=cell_value(nr,'revenueusd');d,dd=cell_value(pr,'revenueusd')
    if nn.startswith('HELD')or dd.startswith('HELD'):r.update(state='HELD',reason=nn if nn.startswith('HELD')else dd)
    elif n is None or d is None or n<=0 or d<=0:r.update(reason='SOURCE_NULL_NONPOSITIVE_OR_MISSING_REVENUE')
    else:
     ratio=F(n)/F(d);r.update(state='FINITE_RANK_INPUT',reason=None,ratio=str(ratio));valid.append((ratio,int(sid.split(':')[1]),sid))
  out[sid]=r
 for i,(_,_,sid)in enumerate(sorted(valid,key=lambda x:(-x[0],x[1])),1):out[sid]['rank']=i
 return out

def weighted_rank(ranks,sid,carrier_status):
 if carrier_status!='VALID_CARRIER':return None,'HELD'if carrier_status.startswith('HELD')else'SOURCE_NULL',carrier_status
 cells=[r.get(sid)for r in ranks]
 if any(x is None or x['rank']is None for x in cells):
  held=next((x for x in cells if x is not None and x['state']=='HELD'),None)
  return None,'HELD'if held else'SOURCE_NULL',held['reason']if held else'MISSING_ONE_OF_FIVE_HISTORICAL_RANKS'
 return sum((F(w)*r['rank']for w,r in zip([5,4,3,2,1],cells)),F(0))/15,'FINITE',None

def ratio_current(row):
 rev,rs=cell_value(row,'revenue');rnd,ds=cell_value(row,'rnd')
 if rs.startswith('HELD')or ds.startswith('HELD'):return None,'HELD_CURRENT_RD_INTENSITY_INPUT'
 if rev is None or rnd is None or rev<=0 or rnd<=0:return None,'SOURCE_NULL_NONPOSITIVE_OR_MISSING_CURRENT_RD_INTENSITY'
 with localcontext()as c:c.prec=80;c.rounding=ROUND_HALF_EVEN;return rnd/rev,'VALID'

def rd_case(rows,target):
 order=rd.annual_order(rows)
 if order['state']!='ORDERED':return {'state':order['state'],'value':None,'gammas':[],'annual_inputs':[]}
 ordered=order['rows'];positions=[i for i,r in enumerate(ordered)if r['reportperiod']==target['reportperiod']]
 if len(positions)!=1:return {'state':'HELD_ANNUAL_TARGET_AMBIGUOUS','value':None,'gammas':[],'annual_inputs':[]}
 t=positions[0];ordered=ordered[:t+1];t=len(ordered)-1;X=[];Y=[];XS=[];YS=[]
 for i,r in enumerate(ordered):
  rev,rs=cell_value(r,'revenue');rnd,ds=cell_value(r,'rnd');usd,us=cell_value(r,'revenueusd');prev,ps=cell_value(ordered[i-1],'revenueusd')if i else(None,'SOURCE_NULL_NO_PREVIOUS_ROW')
  xstate=next((s for s in [rs,ds]if s.startswith('HELD')),None);ystate=next((s for s in [us,ps]if s.startswith('HELD')),None)
  x,y=rd.transformed(rev if not xstate else None,rnd if not xstate else None,usd if not ystate else None,prev if not ystate else None)
  X.append(x);Y.append(y);XS.append(xstate or'VALID_OR_SOURCE_NULL');YS.append(ystate or'VALID_OR_SOURCE_NULL')
 years=[r['fiscal_year']for r in ordered];gammas=[]
 for n in range(1,6):
  pos=list(range(max(0,t-7),t+1));start=t
  while start>0 and years[start]-years[start-1]==1:start-=1
  fpos=list(range(max(start,t-7),t+1));requiredx={i-n for i in set(pos+fpos)if i>=n};bad=[XS[j]for j in requiredx if XS[j].startswith('HELD')]+[YS[i]for i in pos if YS[i].startswith('HELD')]
  if bad:g={'state':'HELD_REQUIRED_RAW_WINDOW_INPUT','slope':None,'input_reasons':sorted(set(bad))}
  else:g=rd.gamma(X,Y,years,t,n)
  g.update(lag=n,window_row_positions=pos,frequency_row_positions=fpos);gammas.append(g)
 avg=rd.mean_available(gammas)
 return {'state':avg['state'],'value':avg['value'],'gammas':gammas,'annual_inputs':[{'reportperiod':r['reportperiod'],'fiscalperiod':r['fiscalperiod'],'input_cells':refs(r,['revenue','rnd','revenueusd'])}for r in ordered[max(0,t-12):]],'fiscal_years':[r['fiscal_year']for r in ordered]}

def rd_cohort(histories,pool,m):
 cases=[]
 for sid in sorted(pool,key=lambda s:int(s.split(':')[1])):
  rows=histories.get(sid,[]);current=[]
  for row in rows:
   try:iscurrent=month(row['reportperiod'])+6==m
   except (ValueError,TypeError):continue
   if iscurrent:current.append(row)
  if not current:continue # No new annualobservationinthismodelcohort, notartificialmonthlycarry member.
  item={'security_id':sid,'cohort':period(m),'reportperiod':None,'ratio':None,'bin':None,'state':'SOURCE_NULL','value':None,'reason':None,'gammas':[],'annual_inputs':[],'current_input_cells':[]}
  if len(current)!=1:item.update(state='HELD_DUPLICATE_ANNUAL_COHORT_ROWS',reason='AMBIGUOUS_CURRENT_COHORT');cases.append(item);continue
  row=current[0];item.update(reportperiod=row['reportperiod'],current_input_cells=refs(row,['revenue','rnd']));ss=structure(row)
  if ss!='VALID_CARRIER':item.update(state=ss,reason=ss);cases.append(item);continue
  ratio,rs=ratio_current(row);item['ratio']=str(ratio)if ratio is not None else None;item['reason']=rs
  cases.append(item)
 # Complete currentinputusable positiveRDI cohort BEFORE testinggammafinite. Nonpositive ->NaN.
 values=[float(D(x['ratio']))if x['ratio']is not None else np.nan for x in cases]
 if not cases:return cases
 labels=pd.qcut(pd.Series(values,dtype='float64'),q=3,labels=False,duplicates='drop')+1
 for item,lab in zip(cases,labels):
  if item['ratio']is None:
   item['state']='HELD'if str(item['reason']).startswith(('HELD','AMBIGUOUS'))else'SOURCE_NULL';continue
  item['bin']=None if pd.isna(lab)else int(lab)
  if item['bin']!=3:item.update(state='SOURCE_NULL',reason='NOT_TOP_ANNUAL_COHORT_TERCILE');continue
  rows=histories[item['security_id']];target=next(r for r in rows if r['reportperiod']==item['reportperiod']);calc=rd_case(rows,target);item.update(calc);item['reason']=None if item['value']is not None else calc['state']
 return cases

def carried_notice_reason(input_cells,notice_rows,clock,notice_clock):
 """Do not rewrite historicalcohort; holdcurrentcarry ifknownfieldscopeunresolved."""
 for n in notice_rows:
  at=notice_clock(n['filing_date'])
  if at is not None and pd.Timestamp(at)<=pd.Timestamp(clock)and any(c['filing_date']<n['filing_date']for c in input_cells):return 'HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT'
 return None

"""Pure arithmetic candidates. No payload reader or execution authorization here."""
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import date,datetime,timezone
import math
FAM_VERSION='PROJECT_NASDAQ_VENDOR_OBSERVED_MONTH_AGE_NOMINAL_FILTER_MOM5_v1'
BETA_VERSION='PROJECT_SHARADAR_FULL_STOCKS_NAMESPACE_PRICEINDEX_TAIL_BETA120ROWS_v1'
AGE_VERSION='PROJECT_NATIVE_FULL_VENDOR_OBSERVED_MONTH_AGE_CENSOR_AWARE_v2'

def month_index(m):
 y,n=map(int,m.split('-'));assert 1<=n<=12;return y*12+n-1

def validate_rows(rows,clock):
 if clock.tzinfo is None:raise ValueError('CLOCK_TIMEZONE_REQUIRED')
 seen=set()
 for r in rows:
  key=(r['permaticker'],r['month'])
  if key in seen:raise ValueError('DUPLICATE_NATIVE_MONTH')
  seen.add(key)
  a=r['assumed_available_at']
  if a.tzinfo is None:raise ValueError('INPUT_CLOCK_TIMEZONE_REQUIRED')
  if a>clock:raise ValueError('INPUT_AFTER_DECISION')

def standalone_age(rows,targets,month,clock,version=AGE_VERSION,source_id='OSAP:2026.10:FirmAge',purpose='stage6_numeric_validation'):
 if source_id!='OSAP:2026.10:FirmAge':raise ValueError('WRONG_AGE_SOURCE_ID')
 if purpose!='stage6_numeric_validation':raise ValueError('WRONG_AGE_PURPOSE')
 if version!=AGE_VERSION:raise ValueError('WRONG_AGE_VERSION')
 validate_rows(rows,clock);lookup={(r['permaticker'],r['month']):r for r in rows};out=[]
 for native in targets:
  r=lookup.get((native,month));z=dict(permaticker=native,month=month,version=version,value=None,decision_at=clock.isoformat())
  if r is None:z['status']='NO_OBSERVED_TARGET_MONTH'
  else:
   count=r['vendor_observed_month_count'];origin=r['vendor_history_origin'];flag=r['vendor_left_censored']
   z.update(input_ordinal=r.get('endpoint_source_row_id'),input_locator=r.get('v16_locator'),assumed_available_at=r['assumed_available_at'].isoformat(),vendor_origin=origin.isoformat(),left_censored=flag)
   if (origin==date(1997,12,31))!=flag:raise ValueError('CENSOR_FLAG_ORIGIN_CONFLICT')
   if not isinstance(count,int)or count<1:raise ValueError('INVALID_OBSERVED_COUNT')
   if flag:z['status']='SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED'
   else:z.update(value=count,status='FINITE_VENDOR_OBSERVED_MONTH_COUNT')
  out.append(z)
 return out

def price_age_filter(r):
 if r['vendor_observed_month_count']<12:return 'EXCLUDED_AGE_LT12'
 if r.get('nominal_price_state')=='SOURCE_NULL':return 'PASS'
 p=r.get('last_observed_closeunadj')
 if not r.get('nominal_price_quality_ready')or p is None or not math.isfinite(p):return 'HELD_NOMINAL_UNKNOWN_OR_QUALITY'
 return 'PASS'if abs(p)>=5 else 'EXCLUDED_ABS_NOMINAL_LT5'

def return_value(r):
 if r.get('return_state')=='SOURCE_NULL':return 0.0
 v=r.get('monthly_price_index_return_last_observed')
 if r.get('monthly_return_status')!=0 or v is None or not math.isfinite(v):return None
 return float(v)

def fam_endpoint(rows,targets,month,clock,qcut):
 """qcut is explicitly pinned source qcut5; rank before final momentum finite check."""
 validate_rows(rows,clock);lookup={(r['permaticker'],month_index(r['month'])):r for r in rows};t=month_index(month);out=[];rank=[]
 for native in targets:
  z=dict(permaticker=native,month=month,version=FAM_VERSION,value=None,lag_month_indices=list(range(t-1,t-6,-1)))
  r=lookup.get((native,t))
  if r is None:z['status']='NO_OBSERVED_TARGET_MONTH'
  else:
   z['status']=price_age_filter(r);z['age']=r['vendor_observed_month_count'];z['left_censored']=r['vendor_left_censored'];z['input_locator']=r.get('v16_locator')
   if z['status']=='PASS':rank.append(z)
  out.append(z)
 if any(z['status'].startswith('HELD_')for z in out):
  for z in rank:z['status']='HELD_INCOMPLETE_ENDPOINT_RANK_REFERENCE'
  return out
 codes=qcut([z['age']for z in rank])
 if len(codes)!=len(rank):raise ValueError('QCUT_SIZE')
 for z,code in zip(rank,codes):
  z['age_quintile']=code;z['rank_reference_n']=len(rank);vals=[];deps=[]
  for j in range(1,6):
   r=lookup.get((z['permaticker'],t-j));p=price_age_filter(r)if r else'NO_OBSERVED_LAG_MONTH'
   vals.append(return_value(r)if p=='PASS'else None);deps.append(dict(month_index=t-j,status=p,locator=r.get('v16_locator')if r else None))
  z['dependencies']=deps
  if code!=1:z['status']='NOT_YOUNGEST_QUINTILE_OR_NO_BIN'
  elif any(v is None for v in vals):z['status']='LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN'
  else:
   v=1.0
   for x in vals:v*=1.0+x
   z.update(value=v-1.0,status='FINITE_PROJECT_MOMENTUM')
 return out

def lower_quantile(values):
 """Finite source-compatible binary64 rank multiplication. NULL ignored; no NaN inference."""
 vals=[float(x)for x in values if x is not None]
 if not vals:return None
 if any(not math.isfinite(x)for x in vals):raise ValueError('NONFINITE_SOURCE_PLUGIN_DOMAIN_PENDING')
 vals.sort();return vals[math.floor((len(vals)-1)*0.05)]

def tail_factor(values,precision=100):
 cut=lower_quantile(values)
 if cut is None:return dict(value=None,status='ALL_SOURCE_NULL',cutoff=None,n=0)
 tail=[float(x)for x in values if x is not None and x<=cut]
 if cut==0:return dict(value=None,status='HELD_SOURCE_LOG_ZERO_CUTOFF',cutoff=cut,n=len(tail))
 with localcontext()as c:
  c.prec=precision;logs=[]
  for x in tail:
   ratio=Decimal.from_float(x)/Decimal.from_float(cut)
   if ratio<=0:return dict(value=None,status='HELD_SOURCE_NONFINITE_LOG_DOMAIN',cutoff=cut,n=len(tail))
   logs.append(ratio.ln())
  avg=sum(logs,Decimal(0))/len(logs)
 return dict(value=str(avg),status='FINITE_DECIMAL_MATHEMATICAL_TAIL',cutoff=cut,n=len(tail))

def rolling_beta(rows,window=120,min_pairs=72):
 """Last observed rows FIRST; pair-null drop SECOND. Singular/nonfinite never guessed."""
 if window!=120 or min_pairs!=72:raise ValueError('UNREGISTERED_WINDOW')
 out=[];last=None
 for i,r in enumerate(rows):
  m=month_index(r['month'])
  if last is not None and m<=last:raise ValueError('DUPLICATE_OR_UNSORTED_MONTH')
  last=m;w=rows[max(0,i-window+1):i+1];z=dict(month=r['month'],window_observed_rows=len(w),value=None)
  if any((x is not None and not math.isfinite(float(x)))for a in w for x in [a['ret'],a['tailex']]):z['status']='HELD_NONFINITE_PLUGIN_SEMANTICS'
  else:
   pairs=[(F.from_float(float(a['tailex'])),F.from_float(float(a['ret'])))for a in w if a['ret']is not None and a['tailex']is not None];n=len(pairs);z['valid_pairs']=n
   if n<min_pairs:z['status']='LT72_PAIRS'
   else:
    sx=sum(x for x,y in pairs);sy=sum(y for x,y in pairs);den=n*sum(x*x for x,y in pairs)-sx*sx
    if den==0:z['status']='HELD_SINGULAR_SOURCE_PLUGIN_SEMANTICS'
    else:
     beta=(n*sum(x*y for x,y in pairs)-sx*sy)/den;intercept=(sy-beta*sx)/n
     z.update(value=float(beta),intercept=float(intercept),exact_beta=str(beta),status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT')
  out.append(z)
 return out

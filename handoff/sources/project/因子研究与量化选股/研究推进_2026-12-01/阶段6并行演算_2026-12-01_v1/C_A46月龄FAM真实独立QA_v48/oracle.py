"""Independent scalar specification. No producer imports or payload reader."""
from datetime import date,datetime
from fractions import Fraction as F
from bisect import bisect_left
import math
AGE='PROJECT_NATIVE_FULL_VENDOR_OBSERVED_MONTH_AGE_CENSOR_AWARE_v2';FAM='PROJECT_NASDAQ_VENDOR_OBSERVED_MONTH_AGE_NOMINAL_FILTER_MOM5_v1'
TOL_ABS=1e-12;TOL_REL=1e-10

def codes(ages):
 v=sorted(ages)
 if not v:return [],[]
 edges=[]
 for i in range(6):
  p=i*(1./5)
  if i==5:p=1.
  elif 5*p!=i:p=math.nextafter(p,1.)
  a=(len(v)-1)*p;lo=int(a);hi=min(lo+1,len(v)-1);g=a-lo;x,y=v[lo],v[hi];e=y-(y-x)*(1-g) if g>=.5 else x+(y-x)*g
  if not edges or edges[-1]!=e:edges.append(e)
 return [None if len(edges)<2 else 1 if x==edges[0] else bisect_left(edges,x) for x in ages],edges

def mi(m):a,b=map(int,m.split('-'));return a*12+b-1

def classify(r,score):
 n=r['vendor_observed_month_count'];origin=r['vendor_history_origin'];flag=r['vendor_left_censored'];at=r['assumed_available_at'];why=None
 if type(n)!=int or n<1 or type(flag)!=bool:why='HELD_AGE_TYPE'
 elif (origin==date(1997,12,31))!=flag:why='HELD_CENSOR_ORIGIN_CONFLICT'
 elif at is None or at.tzinfo is None or at>score:why='HELD_INPUT_CLOCK'
 val=r['monthly_price_index_return_last_observed'];s=r['monthly_return_status'];mask=r['endpoint_field_issue_mask'];rr=None
 if type(s)!=int or s not in range(7):rr='UNKNOWN_STATUS_CODE'
 elif at is None or at.tzinfo is None:rr='CLOCK_UNKNOWN'
 elif at>score:rr='CLOCK_AFTER_DECISION'
 elif type(mask)!=int or mask<0:rr='MASK_UNKNOWN'
 elif s==0:
  if val is None or type(val)==bool or not math.isfinite(val):rr='VALID_CODE_VALUE_CONTRADICTION'
  elif mask&800:rr='VALID_CODE_CLOSEADJ_MASK_CONTRADICTION'
 else:rr='REJECTED_CODE_VALUE_CONTRADICTION' if val is not None else {1:'NO_PREVIOUS_OBSERVED_CLASS_MONTH',2:'CALENDAR_MONTH_GAP',3:'CURRENT_ENDPOINT_QUALITY',4:'PREVIOUS_ENDPOINT_QUALITY',5:'ENDPOINT_TIME_NOT_READY',6:'INVALID_ENDPOINT'}[s]
 return why,rr

def filt(r):
 if r['vendor_observed_month_count']<12:return 'EXCLUDED_AGE_LT12'
 p=r['last_observed_closeunadj']
 if not r['nominal_price_quality_ready'] or p is None or not math.isfinite(p):return 'HELD_NOMINAL_UNKNOWN_OR_QUALITY'
 return 'PASS' if abs(p)>=5 else 'EXCLUDED_ABS_NOMINAL_LT5'

def answer(rows,targets,month,score):
 lookup={};errors={};returns={}
 for r in rows:
  key=(r['permaticker'],mi(r['month']))
  if key in lookup:raise ValueError('DUPLICATE_NATIVE_MONTH')
  lookup[key]=r;errors[key],returns[key]=classify(r,score)
 t=mi(month);age=[];fam=[];rank=[];rankclocks=[]
 for p in targets:
  r=lookup.get((p,t));a=dict(permaticker=p,month=month,value=None,version=AGE,decision_at=score.isoformat());z=dict(permaticker=p,month=month,value=None,version=FAM,lag_month_indices=list(range(t-1,t-6,-1)))
  if r is None:a['status']=z['status']='NO_OBSERVED_TARGET_MONTH'
  else:
   a.update(input_ordinal=r['endpoint_source_row_id'],input_locator=r['v16_locator'],assumed_available_at=r['assumed_available_at'].isoformat() if r['assumed_available_at'] else None,vendor_origin=r['vendor_history_origin'].isoformat(),left_censored=r['vendor_left_censored'])
   a['status']=errors[p,t] or ('NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED' if r['vendor_left_censored'] else 'FINITE_VENDOR_OBSERVED_MONTH_COUNT')
   if a['status']=='FINITE_VENDOR_OBSERVED_MONTH_COUNT':a['value']=r['vendor_observed_month_count']
   if errors[p,t]:z['status']='NO_OBSERVED_TARGET_MONTH'
   else:
    rankclocks.append(r['assumed_available_at']);z.update(status=filt(r),age=r['vendor_observed_month_count'],left_censored=r['vendor_left_censored'],input_locator=r['v16_locator'])
    if z['status']=='PASS':rank.append(z)
  age.append(a);fam.append(z)
 if any(z['status'].startswith('HELD_') for z in fam):
  for z in rank:z['status']='HELD_INCOMPLETE_ENDPOINT_RANK_REFERENCE'
 else:
  q,edges=codes([z['age'] for z in rank])
  for z,c in zip(rank,q):
   p=z['permaticker'];vs=[];deps=[];z.update(age_quintile=c,rank_reference_n=len(rank))
   for k in range(t-1,t-6,-1):
    r=lookup.get((p,k));status=filt(r) if r and not errors[p,k] else 'NO_OBSERVED_LAG_MONTH';v=None
    if status=='PASS' and r['monthly_return_status']==0 and r['monthly_price_index_return_last_observed'] is not None and math.isfinite(r['monthly_price_index_return_last_observed']):v=F.from_float(float(r['monthly_price_index_return_last_observed']))
    vs.append(v);deps.append(dict(month_index=k,status=status,locator=r['v16_locator'] if r and not errors[p,k] else None))
   z['dependencies']=deps
   if c!=1:z['status']='NOT_YOUNGEST_QUINTILE_OR_NO_BIN'
   elif any(v is None for v in vs):z['status']='LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN'
   else:
    prod=F(1)
    for v in vs:prod*=1+v
    z.update(value=float(prod-1),exact_fraction=str(prod-1),status='FINITE_PROJECT_MOMENTUM')
  # Producer's adapter-specific invalid clock errors fail the whole endpoint reference.
 endpoint_bad=any(errors.get((p,t)) for p in targets)
 for z in fam:
  p=z['permaticker'];times=list(rankclocks);why='HELD_INCOMPLETE_ENDPOINT_RANK_REFERENCE' if endpoint_bad else None
  if not endpoint_bad and z.get('age_quintile')==1:
   for k in range(t-1,t-6,-1):
    r=lookup.get((p,k))
    if r is not None:
     if errors[p,k]:why=errors[p,k]
     else:
      times.append(r['assumed_available_at'])
      if filt(r)=='PASS' and returns[p,k] is not None:why='HELD_REQUIRED_LAG_'+returns[p,k]
  if why:z.update(value=None,status=why);z.pop('exact_fraction',None)
  z['assumed_available_at']=max(times+[score]).isoformat()
 return age,fam,dict(endpoint_prefilter_n=len(rank),age_codes=[(z['permaticker'],z.get('age_quintile')) for z in rank],edges=codes([z['age'] for z in rank])[1],momentum_not_prerank_filtered=True)

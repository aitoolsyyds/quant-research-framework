"""REAL supply adaptation only; reused A18/Q9 mathematics, not ARTIFICIAL DTO."""
from pathlib import Path
from datetime import datetime,date
import importlib.util,sys,math
P=Path(__file__).resolve().parent.parent

def module(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
K=module('A46_A18_pure',P/'A_FAM_Beta数学与投影预算_v18/math_kernel.py')
Q=module('A46_Q9_pure',P/'A_完整总体与市场余项_v9/source_qcut.py')
S=module('A46_D26_state',P/'D_市场共享投影与消费runner_v26/status_policy.py')
VERSION='REAL_NATIVE_AGE_FAM_SUPPLY_A46_v1'

def adapt(raw,clock):
 r=dict(raw);n=r['vendor_observed_month_count'];origin=r['vendor_history_origin'];flag=r['vendor_left_censored'];at=r['assumed_available_at']
 reason=None
 if type(n)is not int or n<1 or type(flag)is not bool:reason='HELD_AGE_TYPE'
 elif (origin==date(1997,12,31))!=flag:reason='HELD_CENSOR_ORIGIN_CONFLICT'
 elif at is None or at.tzinfo is None or at>clock:reason='HELD_INPUT_CLOCK'
 p=r.get('last_observed_closeunadj')
 r['nominal_price_state']='VALID'if r['nominal_price_quality_ready']is True and type(p)in(int,float)and math.isfinite(p)else'UNKNOWN'
 c=S.classify(r['monthly_price_index_return_last_observed'],r['monthly_return_status'],at,clock,'monthly',S.STRICT,quality_mask=r['endpoint_field_issue_mask'])
 r.update(return_state=c.state,return_reason=c.reason)
 return r,reason

def compute(rows,targets,month,clock,qualification_locator):
 adapted=[];errors={};lookup={}
 for raw in rows:
  key=(raw['permaticker'],raw['month'])
  if key in lookup:raise ValueError('DUPLICATE_NATIVE_MONTH')
  r,why=adapt(raw,clock);lookup[key]=r
  if why:errors[key]=why
  # Rejected-time rows must not enter pure arithmetic; dependency errors retained.
  else:adapted.append(r)
 age=K.standalone_age(adapted,targets,month,clock)
 fam=K.fam_endpoint(adapted,targets,month,clock,lambda ages:Q.source(ages,5)[0])
 t=K.month_index(month);ms=lambda i:f'{i//12:04}-{i%12+1:02}'
 endpoint_bad=any((n,month)in errors for n in targets)
 rankclocks=[lookup[n,month]['assumed_available_at']for n in targets if(n,month)in lookup and(n,month)not in errors]
 for z in age:
  n=z['permaticker'];why=errors.get((n,month))
  if why:z.update(value=None,status=why)
  if z['status']=='SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED':z['status']='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED'
  z.update(source_id='OSAP:2026.10:FirmAge',origin='REAL',adapter_version=VERSION,raw_kind='integer',source_version='9f053398c4995651d822e90d81526d0644c6f3e5',published_at=None,available_at=None,qualification_locator=qualification_locator,unit='OBSERVED_MONTH_COUNT')
 for z in fam:
  n=z['permaticker'];times=list(rankclocks);why=None
  if endpoint_bad:why='HELD_INCOMPLETE_ENDPOINT_RANK_REFERENCE'
  elif z.get('age_quintile')==1:
   for j in range(1,6):
    key=(n,ms(t-j));raw=lookup.get(key)
    if key in errors:why=errors[key]
    if raw and key not in errors:
     times.append(raw['assumed_available_at'])
     if K.price_age_filter(raw)=='PASS'and raw['return_state']=='HELD':why='HELD_REQUIRED_LAG_'+raw['return_reason']
  if why:z.update(value=None,status=why)
  z.update(source_id='OSAP:2026.10:FirmAgeMom',origin='REAL',adapter_version=VERSION,raw_kind='float',source_version='9f053398c4995651d822e90d81526d0644c6f3e5',decision_at=clock.isoformat(),published_at=None,available_at=None,assumed_available_at=max(times+[clock]).isoformat(),qualification_locator=qualification_locator,unit='SIMPLE_PRICE_INDEX_MOMENTUM')
  # Final clock includes declared qualification and all rank endpoints; no irrelevant old-group lag.
 return age,fam

"""Artificial supplied-input context, delegating formula math to pinned A kernels.
No reader, registry, stock selection, labels, scores, or real-data authorization.
"""
import hashlib,importlib.util,json,math,re,sys
from datetime import date,datetime
from pathlib import Path
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parent
SPECS=json.loads((ROOT/'specs.json').read_text())['records']
VERSION='D29_ARTIFICIAL_SHARED_CALENDAR_CONTEXT_v1'
RETURN_BASIS='DECIMAL_RETURN'
PRICE_BASIS='SNAPSHOT_CLOSEADJ_NATIVE_PRICE_INDEX'
HIGH52_BASIS='ALREADY_SPLIT_ADJUSTED_P'
STATES={'VALID','PROVED_SOURCE_NULL','HELD'}

def month_number(s):
 if not isinstance(s,str) or not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])',s):raise ValueError('STRICT_YYYY_MM_REQUIRED')
 d=date.fromisoformat(s+'-01');return d.year*12+d.month-1

def month_string(n):return f'{n//12:04d}-{n%12+1:02d}'
def clock(s):
 if not isinstance(s,str):raise ValueError('AWARE_CLOCK_REQUIRED')
 d=datetime.fromisoformat(s.replace('Z','+00:00'))
 if d.tzinfo is None or d.utcoffset() is None:raise ValueError('AWARE_CLOCK_REQUIRED')
 return d

def numeric(v):
 if type(v) not in (int,float) or not math.isfinite(v):raise ValueError('FINITE_NUMBER_NOT_BOOL_REQUIRED')
 return float(v)

def security(s):
 if not isinstance(s,str) or not s.startswith('ARTIFICIAL:') or len(s)==11:raise ValueError('ARTIFICIAL_NAMESPACE_ONLY')

def validate_row(r,unit,basis):
 security(r['security_id'])
 if r.get('origin')!='ARTIFICIAL' or r.get('unit')!=unit or r.get('basis')!=basis:raise ValueError('ORIGIN_UNIT_OR_BASIS_MISMATCH')
 if r.get('published_at') is not None or r.get('actual_available_at') is not None:raise ValueError('ARTIFICIAL_ASSUMED_CLOCK_ONLY')
 if r['state'] not in STATES:raise ValueError('UNKNOWN_STATE_REQUIRES_EXPLICIT_HELD')
 clock(r['assumed_available_at'])
 if not isinstance(r.get('locator'),str) or not r['locator']:raise ValueError('LOCATOR_REQUIRED')
 if r['state']=='VALID':numeric(r['value'])
 elif r.get('value') is not None:raise ValueError('NONVALID_VALUE_MUST_BE_NULL')
 if r['state']=='PROVED_SOURCE_NULL' and r.get('null_proof')!='ARTIFICIAL_EXPLICIT_SOURCE_NULL':raise ValueError('SOURCE_NULL_PROOF_REQUIRED')
 if r['state']=='HELD' and not r.get('reason'):raise ValueError('HELD_REASON_REQUIRED')
 return dict(r)

class MonthlyContext:
 """Calendar keyed monthly returns; explicit origin makes count independent of NULLs.
 Direct returns may contain proven source NULL. Price-derived returns never invent that proof.
 """
 def __init__(self,rows,origins):
  self.origins={};self.rows={}
  for sid,m in origins.items():security(sid);self.origins[sid]=month_number(m)
  for r in rows:
   r=validate_row(r,RETURN_BASIS,RETURN_BASIS);sid=r['security_id'];m=month_number(r['month'])
   if sid not in self.origins or m<self.origins[sid]:raise ValueError('ROW_OUTSIDE_DECLARED_PROJECT_ORIGIN')
   key=(sid,m)
   if key in self.rows:raise ValueError('DUPLICATE_SECURITY_MONTH')
   self.rows[key]=r

 @classmethod
 def from_daily_endpoints(cls,rows,origins,session_ends):
  """Strict declared exchange last-session endpoint, never last-nonNULL fallback.
  session_ends is a complete month->last-session-date map supplied by caller, not inferred
  from observations. This ARTIFICIAL module does not certify a real exchange calendar.
  """
  ends={}
  for m,d in session_ends.items():
   n=month_number(m)
   if type(d) is not str or date.fromisoformat(d).isoformat()!=d or d[:7]!=m:raise ValueError('BAD_SESSION_ENDPOINT')
   ends[n]=d
  indexed={};max_month={}
  for row in rows:
   r=validate_row(row,'USD_PER_SHARE',PRICE_BASIS);d=r['date']
   if type(d) is not str or date.fromisoformat(d).isoformat()!=d:raise ValueError('STRICT_SESSION_DATE')
   m=month_number(d[:7]);sid=r['security_id'];key=(sid,d)
   if m not in ends or d>ends[m]:raise ValueError('DATE_OUTSIDE_DECLARED_CALENDAR')
   if key in indexed:raise ValueError('DUPLICATE_SECURITY_DATE')
   if sid not in origins or m<month_number(origins[sid]):raise ValueError('ROW_OUTSIDE_DECLARED_PROJECT_ORIGIN')
   if r['state']=='VALID' and r['value']<=0:raise ValueError('POSITIVE_PRICE_REQUIRED')
   indexed[key]=r;max_month[sid]=max(m,max_month.get(sid,m))
  monthly=[]
  for sid,start in origins.items():
   security(sid);first=month_number(start)
   # Caller calendar, including missing observation months, determines logical slots.
   for m in range(first,max_month.get(sid,first)+1):
    if m not in ends:raise ValueError('CALENDAR_MONTH_GAP')
    now=indexed.get((sid,ends[m]));prev=indexed.get((sid,ends.get(m-1,''))) if m>first else None
    deps=[x for x in (prev,now) if x is not None]
    r=dict(security_id=sid,month=month_string(m),origin='ARTIFICIAL',basis=RETURN_BASIS,unit=RETURN_BASIS,value=None,state='HELD',reason='UNKNOWN_ENDPOINT_RETURN',locator=f'derived:{sid}:{month_string(m)}',assumed_available_at=max((x['assumed_available_at'] for x in deps),key=clock) if deps else '1900-01-01T00:00:00Z',dependencies=deps)
    if m==first:r['reason']='LEFT_CENSORED_PROJECT_FIRST_RETURN'
    elif now is not None and prev is not None and now['state']==prev['state']=='VALID':
     r.update(state='VALID',value=now['value']/prev['value']-1,reason=None)
    # Missing/NULL endpoint is NOT proof that original CRSP monthly return was NULL.
    monthly.append(r)
  return cls(monthly,origins)

 def calculate(self,source_id,sid,target_month,signal_at):
  spec=SPECS[source_id];security(sid);signal=clock(signal_at);t=month_number(target_month)
  if spec['group']=='HIGH52':raise ValueError('HIGH52_REQUIRES_DAILY_P_CONTEXT')
  if sid not in self.origins:raise ValueError('UNDECLARED_SECURITY')
  start=self.origins[sid]
  if t<start:raise ValueError('TARGET_PRECEDES_PROJECT_ORIGIN')
  p=spec['parameters'];n=t-start+1
  if spec['group']=='OSAP16':lags=p['lags']
  elif p['kind']=='RET_RI_RATIO':lags=list(range(p['i'],p['j']))
  else:lags=p['annual_lags'] if p['part']=='an' else p['all_lags']
  used=[self.rows.get((sid,t-k)) for k in lags if t-k>=start]
  deps=[r for r in used if r is not None]
  if any(clock(r['assumed_available_at'])>signal for r in deps):return result(spec,sid,target_month,'HELD',None,'FUTURE_INPUT_CLOCK',deps)
  # count guard precedes dependency validity, matching the frozen JKP pure kernel.
  insufficient=spec['group']=='JKP31' and n<p['minimum_count']
  if not insufficient and any(r['state']=='HELD' for r in deps):return result(spec,sid,target_month,'HELD',None,'UNRESOLVED_REQUIRED_RETURN',deps)
  months=[]
  for m in range(start,t+1):
   r=self.rows.get((sid,m));state='STRUCTURAL_PROJECT_BOUNDARY' if r is None else ('UNKNOWN_RETURN' if r['state']=='HELD' else r['state'])
   months.append(dict(month=month_string(m),ret=r['value'] if r else None,operator_state=state))
  out=kernel(spec).calculate(months,p)
  state='FINITE' if out['raw'] is not None else 'HELD' if out['status']=='UNKNOWN_RETURN_INPUT_HOLD' else 'SOURCE_NULL'
  return result(spec,sid,target_month,state,out['raw'],out['status'],deps,dict(kernel_output=out,calendar_slot_count=n,selected_calendar_lags=lags))

class DailyPContext:
 def __init__(self,rows):
  self.rows={}
  for row in rows:
   r=validate_row(row,'USD_PER_SHARE',HIGH52_BASIS);d=r['date']
   if type(d) is not str or date.fromisoformat(d).isoformat()!=d:raise ValueError('STRICT_SESSION_DATE')
   if r['state']=='VALID' and r['value']<=0:raise ValueError('POSITIVE_P_REQUIRED')
   key=(r['security_id'],d)
   if key in self.rows:raise ValueError('DUPLICATE_SECURITY_DATE')
   self.rows[key]=r
 def calculate(self,sid,target_month,signal_at):
  security(sid);t=month_number(target_month);signal=clock(signal_at);spec=SPECS['OSAP:2026.10:High52']
  deps=[r for (s,d),r in sorted(self.rows.items()) if s==sid and t-11<=month_number(d[:7])<=t]
  if any(clock(r['assumed_available_at'])>signal for r in deps):return result(spec,sid,target_month,'HELD',None,'FUTURE_INPUT_CLOCK',deps)
  if any(r['state']=='HELD' for r in deps):return result(spec,sid,target_month,'HELD',None,'UNRESOLVED_REQUIRED_P',deps)
  out=kernel(spec).calculate([dict(date=r['date'],P=r['value'])for r in deps],target_month)
  return result(spec,sid,target_month,'FINITE' if out['raw'] is not None else 'SOURCE_NULL',out['raw'],out['status'],deps,dict(kernel_output=out))

_KERNELS={}
def kernel(spec):
 p=spec['kernel'];path=p['path']
 if path not in _KERNELS:
  b=Path(path).read_bytes()
  if hashlib.sha256(b).hexdigest()!=p['sha256']:raise ValueError('FROZEN_KERNEL_DRIFT')
  module_spec=importlib.util.spec_from_file_location('d29_'+spec['group'],path);module=importlib.util.module_from_spec(module_spec);module_spec.loader.exec_module(module);_KERNELS[path]=module
 return _KERNELS[path]

def result(spec,sid,month,state,raw,reason,deps,extra=None):
 return dict(source_id=spec['source_id'],source_version=spec['source_version'],context_version=VERSION,security_id=sid,period_id=month.replace('-',''),raw_value=raw,state=state,reason=reason,latest_input_available_at=max((r['assumed_available_at']for r in deps),key=clock)if deps else None,clock_basis='ARTIFICIAL_ASSUMED_MAX_USED_DEPENDENCIES',dependency_refs=[dict(month=r.get('month'),locator=r['locator'],state=r['state'],assumed_available_at=r['assumed_available_at'],endpoint_locators=[x['locator'] for x in r.get('dependencies',[])])for r in deps],locators=[r['locator']for r in deps],origin='ARTIFICIAL',author_dataset_equivalence=False,details=extra or {})

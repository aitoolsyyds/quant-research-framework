"""Independent source prefilter state oracle, never imports production gate/math."""
from datetime import datetime
from math import isfinite

def at(s):
 """A16 tz-aware timestamp scalar or ISO wire; never infer a missing timezone."""
 if isinstance(s,datetime):
  value=s
 elif type(s)is str:
  try:value=datetime.fromisoformat(s)
  except ValueError:return None
 else:return None
 try:
  if value.tzinfo is None or value.utcoffset() is None:return None
  # NaT is rejected above; ensure a real datetime scalar and stable ISO wire.
  if type(value.year)is not int:return None
  return value
 except (ValueError,TypeError,OverflowError):return None

def lagmonth(month,j):
 y,m=map(int,month.split('-'));y,m=divmod(y*12+m-1-j,12);return f'{y:04d}-{m+1:02d}'

def expected(bundle):
 p=bundle['prefix'];cut=at(bundle['own']['signal_available_at']);out=[]
 for j,rows in enumerate(bundle['rows'],1):
  if not rows:out.append('ABSENT_CONFIRMED');continue
  assert len(rows)==1
  r=rows[0];c=r['vendor_observed_month_count'];ageat=at(p['count_chain_known_at'])
  age=(p['count_chain_verified'] and type(c)is int and 1<=c<=p['observed_count_through_target'] and p['observed_count_through_target']-c<=j and ageat is not None and ageat<=cut)
  v=r.get('last_observed_closeunadj');clock=at(r.get('assumed_available_at'));mask=r.get('endpoint_field_issue_mask')
  price=(r.get('nominal_price_quality_ready')is True and type(v)in(int,float) and isfinite(v) and v>0 and type(mask)is int and not(mask&832) and clock is not None and clock<=cut)
  if age and c<12:out.append('FILTERED_AGE_LT12')
  elif price and abs(v)<5:out.append('FILTERED_NOMINAL_LT5')
  elif age and price:out.append('PRESENT_PREFILTER_PASS')
  else:out.append('HELD_LAG_EVIDENCE')
 fatal={'ABSENT_CONFIRMED','FILTERED_AGE_LT12','FILTERED_NOMINAL_LT5'}
 state='SOURCE_NULL'if any(s in fatal for s in out)else('PENDING_REFERENCE_AND_RETURN_POLICY'if all(s=='PRESENT_PREFILTER_PASS'for s in out)else'HELD_LAG_EVIDENCE')
 return dict(native=bundle['own']['native'],month=bundle['own']['month'],lag_statuses=out,state_candidate=state)

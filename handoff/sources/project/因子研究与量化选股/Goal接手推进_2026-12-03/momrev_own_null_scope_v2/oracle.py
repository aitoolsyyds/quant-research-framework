"""Independent original C47 leaf truth table. No producer/predicate import."""
from datetime import datetime
import math

def expected(b):
 assert b['complete_prefix_proven']is True
 statuses=[]
 for point in b['points']:
  observation=point['observation']
  if observation=='CONFIRMED_ABSENT':status='KNOWN_DOMAIN_INVALID'
  elif observation!='OBSERVED':status='UNKNOWN_CENSUS'
  else:
   r=dict(point['row'])
   if r.get('closeadj_nonfinite_wire')is not None:r['last_observed_closeadj']=float(r['closeadj_nonfinite_wire'])
   flag=r.get('last_price_is_calendar_final_session');mask=r.get('endpoint_field_issue_mask');v=r.get('last_observed_closeadj')
   # Ordered short circuit is important: explicit non-final is knowninvalid,
   # while missing mask on a final row would make frozen expression invalid.
   if not flag:status='KNOWN_DOMAIN_INVALID'
   elif type(mask)is not int:status='UNKNOWN_SCHEMA'
   elif mask&800:status='KNOWN_DOMAIN_INVALID'
   elif v is None:status='KNOWN_DOMAIN_INVALID'
   elif type(v)not in(int,float):status='UNKNOWN_SCHEMA'
   elif not math.isfinite(v)or v<=0:status='KNOWN_DOMAIN_INVALID'
   else:
    try:
     t=r.get('assumed_available_at');t=datetime.fromisoformat(t)if type(t)is str else t
     event=datetime.fromisoformat(point['event_ready_at'])
     status='VALID'if isinstance(t,datetime)and t.utcoffset()is not None and t==event else 'UNKNOWN_CLOCK'
    except (ValueError,TypeError):status='UNKNOWN_CLOCK'
  statuses.append(status)
 assert len(statuses)==31
 invalid=[i for i,v in enumerate(statuses)if v=='KNOWN_DOMAIN_INVALID']
 lags=[1,2,3,4,5,6]+list(range(13,38))
 if invalid:return dict(state_candidate='SOURCE_NULL',reason='OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID',witness_lag=lags[invalid[0]],endpoint_states=statuses)
 if set(statuses)!={'VALID'}:return dict(state_candidate='HELD',reason='OWN_REQUIRED_STRICT_INDEX_EVIDENCE_UNKNOWN',witness_lag=None,endpoint_states=statuses)
 return dict(state_candidate='PENDING_REFERENCE_AND_NUMERICAL_BRANCH',reason='COMPLETE_OWN_STRICT_INDEX_CHAIN_NOT_FINAL_FACTOR',witness_lag=None,endpoint_states=statuses)

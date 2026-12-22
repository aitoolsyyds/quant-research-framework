"""Adopted project native-provider-observed-month gate, not original CRSP SMT age."""
from datetime import datetime
import re
PROJECT='PROJECT_JAN4_DECISION_NASDAQ_MOMVOL_FIXED_INDEX_SPLIT_VOLUME_QCUT_v1'
FIRMAGE='REAL_FIRMAGE_OWN_ELIGIBILITY_AND_COMPLETE_NATIVE_OBSERVATION_PREFIX_V2'
SOURCE='9f053398c4995651d822e90d81526d0644c6f3e5'
def at(v):
 if isinstance(v,datetime):d=v
 elif type(v)is str:
  try:d=datetime.fromisoformat(v)
  except ValueError:return None
 else:return None
 try:return d if d.tzinfo is not None and d.utcoffset()is not None and type(d.year)is int else None
 except (ValueError,TypeError):return None

def classify(fact,*,fact_pin_verified=False,prefix_binding_verified=False):
 """Caller must bind complete source buffers/digest to this certified current fact.

 No historical output eligibility, price, volume or return values enter the gate.
 """
 r=dict(native=fact.get('native'),month=fact.get('month'),project_version=PROJECT,state_candidate='HELD',reason='UNBOUND_NATIVE_OBSERVATION_PREFIX',final_factor_certified=False,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0)
 if fact_pin_verified is not True or prefix_binding_verified is not True:return r
 if fact.get('source_id')!='OSAP:2026.10:FirmAge'or fact.get('context_version')!=FIRMAGE or fact.get('source_version')!=SOURCE:
  r['reason']='SOURCE_CONTEXT_IDENTITY';return r
 if type(fact.get('native'))is not int or fact['native']<=0 or type(fact.get('month'))is not str or re.fullmatch(r'(201[0-9]|202[0-5])-(0[1-9]|1[0-2])',fact['month'])is None:
  r['reason']='NATIVE_MONTH_IDENTITY';return r
 cutoff=at(fact.get('signal_available_at'));known=at(fact.get('latest_input_available_at'))
 if cutoff is None or known is None or known>cutoff:
  r['reason']='NATIVE_OBSERVATION_COUNT_CLOCK';return r
 count=fact.get('observed_prefix_count')
 if fact.get('prefix_complete')is not True or type(count)is not int or count<0:
  r['reason']='NATIVE_OBSERVATION_COUNT_UNPROVED';return r
 # Current absence is separate from the source's terminal observed-age filter.
 if fact.get('target_observation')!='OBSERVED' or count<1:
  r['reason']='CURRENT_OBSERVED_ROW_REQUIRED_FOR_AGE_FILTER';return r
 r['observed_count']=count;r['latest_required_at']=known.isoformat()
 if count<24:r.update(state_candidate='SOURCE_NULL',reason='ADOPTED_PROJECT_OBSERVED_MONTH_COUNT_LT24')
 else:r.update(state_candidate='PENDING_REFERENCE',reason='OWN_PROJECT_OBS24_PASSED_NO_QCUT_OR_FACTOR')
 return r

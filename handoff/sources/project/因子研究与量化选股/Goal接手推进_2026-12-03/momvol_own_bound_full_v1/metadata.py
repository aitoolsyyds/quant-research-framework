"""Independent integer expected metadata, no production classify/count_gate."""
from datetime import date,datetime
from shared import canonical,need,PV,CV,interface

def expected_result(bundle,expected,scope):
 f=bundle['fact'];a=expected['admitted_prefix'];origin=bundle['origin'];first=origin['first_project_source_date'];upper=None
 if first is not None:
  d=date.fromisoformat(first);y,m=map(int,f['month'].split('-'));upper=max(0,12*(y-d.year)+m-d.month+1)
 proof=dict(native=f['native'],month=f['month'],source_version=interface.gate.old.SOURCE,project_version=interface.gate.old.PROJECT,upper=upper,source_first_date=first,coverage_model_at=scope['clocks'][f['month']],namespaces=origin['namespaces'],source_pins=origin['source_pins'],actual_available_at=None,actual_published_at=None,scope_input_refs=scope['source_inputs'],not_issuer_or_ipo_age=True)
 latest=f['latest_input_available_at'];lower=a['lower'];state=expected['state_candidate']
 if not a['current_observed']or lower<1:reason='CURRENT_OBSERVED_ROW_REQUIRED_FOR_AGE_FILTER';need(state=='HELD','ABSENCE_IS_HELD_NOT_FINAL_NULL')
 elif upper is not None and lower>upper:reason='LOWER_UPPER_CONTRADICTION';need(state=='HELD','CONTRADICTORY_BOUNDS_HELD')
 else:
  latest=max(datetime.fromisoformat(latest),datetime.fromisoformat(proof['coverage_model_at'])).isoformat()
  if lower>=24:reason='OWN_PROJECT_OBS24_LOWER_PASSED_NO_QCUT_OR_FACTOR';need(state=='PENDING_REFERENCE','LOWER24_PENDING')
  elif upper is not None and upper<24:reason='ADOPTED_PROJECT_OBSERVED_MONTH_UPPER_LT24';need(state=='SOURCE_NULL','PROVEN_UPPER_LT24_NULL')
  else:reason='UNKNOWN_OBSERVATION_AGE_NOT_IPO';need(state=='HELD','UNKNOWN_UPPER_NOT_ZERO')
 return dict(project_version=interface.gate.old.PROJECT,state_candidate=state,reason=reason,latest_required_at=latest,input_admission=a,upper_proof=proof,gate_protocol='MOMVOL_PROJECT_OBS_MONTH_BOUND_V2')
def expected_canonical(bundle,expected,scope):return canonical(bundle['fact'],expected_result(bundle,expected,scope),bundle)
def check_canonical(actual,bundle,expected,scope):
 want=expected_canonical(bundle,expected,scope);need(actual==want,'EXACT_INDEPENDENT_CANONICAL_BOUND_METADATA')
 need(actual['project_version']==PV and actual['context_version']==CV and actual['source_id']=='OSAP:2026.10:MomVol'and actual['own_qualification']['state']==1,'CANONICAL_SOURCE_AND_OWNQUAL')
 need(len(actual['snapshot_id'])==64 and all(c in '0123456789abcdef'for c in actual['snapshot_id'])and bundle['fact']['input_bundle']==scope['source_inputs']['monthly_input_ready'],'EXACT_SOURCE_SNAPSHOT')
 need(datetime.fromisoformat(actual['own_qualification']['known_at'])<=datetime.fromisoformat(actual['signal_available_at']),'OWN_QUALIFICATION_CLOCK')
 need(datetime.fromisoformat(actual['latest_input_available_at'])<=datetime.fromisoformat(actual['signal_available_at']),'REQUIRED_MODEL_CLOCK')
 return want

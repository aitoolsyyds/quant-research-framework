"""Pure input interfaces over existing admitted A16/FirmAge buffers; no IO or prices."""
from datetime import date
from hashlib import sha256
import json
import gate

def need(x,why):
 if not x:raise ValueError(why)
def upper_for(fact,origin,scope):
 n,m=fact['native'],fact['month'];need(origin['native']==n and str(n) in scope['targets'] and m in scope['targets'][str(n)],'UPPER_SCOPE_NATIVE_MONTH');signal=scope['clocks'][m];need(gate.old.at(signal)==gate.old.at(fact['signal_available_at']),'SCOPE_SIGNAL_CLOCK')
 first=origin['first_project_source_date'];upper=None
 if first is not None:
  d=date.fromisoformat(first);y,mo=map(int,m.split('-'));upper=max(0,(y-d.year)*12+mo-d.month+1)
 return dict(native=n,month=m,source_version=gate.old.SOURCE,project_version=gate.old.PROJECT,upper=upper,source_first_date=first,coverage_model_at=signal,namespaces=origin['namespaces'],source_pins=origin['source_pins'],actual_available_at=None,actual_published_at=None,scope_input_refs=scope['source_inputs'],not_issuer_or_ipo_age=True)

def admit_case(fact,native_rows,scope,*,artifact_pins_verified=False,complete_native_bundle_verified=False):
 """Caller reuses existing FAM buffer reader/pin admission; never treats subset rows as complete."""
 need(artifact_pins_verified is True and complete_native_bundle_verified is True,'ACTUAL_PIN_AND_COMPLETE_BUNDLE_ADMISSION_REQUIRED');n=fact['native'];m=fact['month'];need(str(n) in scope['targets'] and m in scope['targets'][str(n)],'OUTPUT_SCOPE_ONLY');need(fact.get('input_bundle')==scope['source_inputs']['monthly_input_ready'],'ORIGINAL_MONTHLY_BUNDLE');need(fact.get('source_version')==gate.old.SOURCE and fact.get('context_version')==gate.old.FIRMAGE,'ORIGINAL_SOURCE_CONTEXT');cut=gate.old.at(fact['signal_available_at']);need(cut is not None and cut==gate.old.at(scope['clocks'][m]),'OWN_SIGNAL_CLOCK')
 rows=sorted(native_rows,key=lambda x:x['month']);need(all(r['permaticker']==n for r in rows) and len({r['month'] for r in rows})==len(rows),'WHOLE_NATIVE_UNIQUE_MONTHS');rows=[r for r in rows if r['month']<=m];h=sha256();origin=None;latest=None;current=None;seen_ordinals=set()
 for count,row in enumerate(rows,1):
  need(row.get('source_observed_month_row') is True,'ONLY_ACTUAL_OBSERVED_MONTH_ROWS_NOT_DENSE_GRID');date.fromisoformat(row['month']+'-01');date.fromisoformat(str(row['first_observed_date']));need(type(row.get('endpoint_source_row_id'))is int and row['endpoint_source_row_id']>=0,'TYPED_ORIGINAL_SOURCE_ORDINAL')
  if origin is None:origin=row['first_observed_date']
  ns=row.get('endpoint_source_namespace_id',1);need(type(ns)is int and ns==(2 if n in [641563,641950] else 1),'HISTORICAL_NAMESPACE_ROLE');ordinal_key=(ns,row['endpoint_source_row_id']);need(ordinal_key not in seen_ordinals,'UNIQUE_HISTORICAL_SOURCE_ORDINAL');seen_ordinals.add(ordinal_key)
  at=gate.old.at(row['assumed_available_at']);need(at is not None and at<=cut and type(row.get('vendor_observed_month_count'))is int and row['vendor_observed_month_count']==count and str(row['vendor_history_origin'])==str(origin),'RAW_PREFIX_COUNT_ORIGIN_CLOCK');latest=max(latest,at) if latest else at
  h.update(json.dumps([row['month'],row['endpoint_source_row_id'],count,str(row['first_observed_date']),str(row['assumed_available_at'])],separators=(',',':')).encode()+b'\n')
  if row['month']==m:current=row
 need(fact.get('prefix_complete') is True and type(fact.get('observed_prefix_count'))is int and fact['observed_prefix_count']==len(rows) and fact['prefix_observation_sha256']==h.hexdigest(),'INDEPENDENT_RAW_PREFIX_COUNT_DIGEST');known=gate.old.at(fact.get('latest_input_available_at'));need(known is not None and known<=cut and (latest is None or latest<=known),'COUNT_PROOF_ASOF')
 need(fact['target_observation']==('OBSERVED' if current is not None else 'CONFIRMED_NO_OBSERVATION'),'CURRENT_ROW_CENSUS');need(fact.get('target_input_ordinal')==(current['endpoint_source_row_id'] if current else None),'CURRENT_ORIGINAL_ORDINAL')
 if current is not None:
  ns=current.get('endpoint_source_namespace_id',1);expected=2 if n in [641563,641950] else 1;need(type(ns)is int and ns==expected,'CURRENT_NAMESPACE_ROLE')
 return dict(native=n,month=m,lower=len(rows),current_observed=current is not None,prefix_complete=True,proof_clock=known.isoformat(),prefix_digest=h.hexdigest(),source_origin=str(origin) if origin is not None else None,namespace_independently_checked=True)

def producer_case(fact,raw_rows,scope,origin,*,artifact_pins_verified=False,complete_native_bundle_verified=False,upper_sidecar_verified=False):
 admitted=admit_case(fact,raw_rows,scope,artifact_pins_verified=artifact_pins_verified,complete_native_bundle_verified=complete_native_bundle_verified)
 if upper_sidecar_verified and admitted['source_origin'] is not None and origin['first_project_source_date'] is not None:need(admitted['source_origin']==origin['first_project_source_date'],'PREFIX_AND_NAMESPACE_UNION_ORIGIN_CONFLICT')
 upper=upper_for(fact,origin,scope) if upper_sidecar_verified else None
 result=gate.classify(fact,fact_pin_verified=True,prefix_binding_verified=True,upper_proof=upper,upper_binding_verified=upper_sidecar_verified)
 result.update(gate_protocol='MOMVOL_PROJECT_OBS_MONTH_BOUND_V2',input_admission=admitted,upper_proof=upper,reference_membership_changed=False,source_obs24_after_qcut=True)
 return result


def oracle_case(fact,raw_rows,scope,origin,*,artifact_pins_verified=False,complete_native_bundle_verified=False,upper_sidecar_verified=False):
 # Shares only input admission; direct integer expected rule does not import production/C47.
 import oracle
 admitted=admit_case(fact,raw_rows,scope,artifact_pins_verified=artifact_pins_verified,complete_native_bundle_verified=complete_native_bundle_verified)
 need(origin['native']==fact['native'],'ORACLE_UPPER_NATIVE')
 if upper_sidecar_verified and admitted['source_origin'] is not None and origin['first_project_source_date'] is not None:need(admitted['source_origin']==origin['first_project_source_date'],'ORACLE_NAMESPACE_ORIGIN_CONFLICT')
 result=oracle.expected(admitted['lower'],origin['first_project_source_date'],fact['month'],current_observed=admitted['current_observed'],prefix_verified=admitted['prefix_complete'],known_at=admitted['proof_clock'],cutoff=fact['signal_available_at'],upper_coverage_verified=upper_sidecar_verified)
 return dict(native=fact['native'],month=fact['month'],state_candidate=result,admitted_prefix=admitted,upper_origin=origin,intended_before_producer=True,execution_order_certified=False,production_gate_called=False,qcut_calls=0,formal_credit=0,effects=False)

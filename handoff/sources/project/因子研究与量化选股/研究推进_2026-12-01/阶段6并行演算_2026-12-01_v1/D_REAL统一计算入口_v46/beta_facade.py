"""Supply mandatory complete reference months to existing adopted beta_window. No spool/CLI reader."""
VERSION='D46_BETA_SUPPLIED_REFERENCE_WINDOW_FACADE_V1'
def calculate(source_id,objects,security_ids,period,signal,outer_origin):
 module=objects['module'];proof=objects.get('reference_proof',{});
 if proof.get('origin')!=outer_origin or objects.get('_d46_input_origin')!=outer_origin:raise ValueError('REFERENCE_OR_PREPARED_ORIGIN_MISMATCH')
 tail=objects.get('tail_by_month');clocks=objects.get('month_clocks');histories=objects.get('target_histories')
 if not proof.get('source_manifest')or proof.get('full_namespace_census')is not True or not proof.get('known_excluded_counts_retained')or not proof.get('unknown_states_retained'):raise ValueError('EXPLICIT_COMPLETE_REFERENCE_SUPPLY_PROOF_REQUIRED')
 if not isinstance(tail,dict)or not isinstance(clocks,dict)or not isinstance(histories,dict):raise ValueError('TYPED_REFERENCE_MONTHS_AND_TARGET_HISTORIES')
 if proof.get('origin')=='REAL'and(proof.get('native_classes')!=16969 or proof.get('months')!=277):raise ValueError('FULL_ADOPTED_REAL_REFERENCE_DOMAIN_NOT_TARGET_PROXY')
 rows=[]
 for sid in security_ids:
  history=histories.get(sid)
  if history is None:z=dict(value=None,status='NO_OBSERVED_TARGET_HISTORY',latest_required_assumed_at=None)
  elif history and history[-1]['month'].replace('-','')!=period:z=dict(value=None,status='NO_OBSERVED_TARGET_MONTH',latest_required_assumed_at=None)
  else:z=module.beta_window(history,tail,clocks,accepted_v16_rules=True)
  rows.append(dict(z,source_id=source_id,source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=module.VERSION,origin='REAL'if outer_origin=='REAL'else'ARTIFICIAL',test_only=outer_origin!='REAL',security_id=sid,period_id=period,context_version=VERSION,unit='PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE',published_at=None,available_at=None,reference_source_manifest=proof['source_manifest']))
 return rows

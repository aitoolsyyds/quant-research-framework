from common_final import *
from collections import Counter
import copy

BASE=STAGE/'A_用途合同/final_stage5_registry_v1/effective_data_use_registry.json'
C=STAGE/'C_阶段5最终用途门槛复核_v1';B=STAGE/'B_阶段5价格与单位绑定复核_v1';D=STAGE/'D_阶段5绑定独立审查_v1'
READY='PROPOSED_DATA_READY_FOR_SCOPED_NUMERIC_VALIDATION_AFTER_STAGE5_SIGNOFF';HELD='PARTIAL_FOUNDATION_ORIGINAL_DEFINITION_DATA_USE_BLOCKED'

def main():
 table_names=set(read_json(HERE/'catalog.json')['tables'])
 base=read_json(BASE);gates=read_json(C/'use_gates.json');ci={x['source_id']:x for x in read_json(C/'1153_use_review_index.json')};overlay=read_json(B/'price_use_binding_overlay_draft.json');patch=read_json(B/'role_patch_application_draft.json');money=read_json(B/'daily_money_use_index.json');money_contract=read_json(B/'money_handoff_contract_draft.json')
 checked(overlay['base_registry']);assert overlay['base_registry']['path']==str(BASE) and len(base)==1153 and len(ci)==1153
 rows=[];statuschanges=[];rolechanges=[];oldcounts=Counter();newcounts=Counter();patches={x['source_id']:x for x in patch['entries']};binds={x['source_id']:x for x in overlay['entries']};moneyids=set(money['source_ids']);hold3={'OSAP:2026.10:TrendFactor','OSAP:2026.10:DolVol','OSAP:2026.10:Illiquidity'}
 assert len(patches)==23 and len(moneyids)==125 and set(patches)==set(binds) and hold3.issubset(patches)
 for original in base:
  x=copy.deepcopy(original);sid=x['source_id'];old=x['numerical_validation_data_readiness_proposal']['status'];oldcounts[old]+=1;x['effective_registry_version']=VERSION;x['current_execution_entry']=str(HERE/'effective_data_use_registry_candidate.json');x['registry_status']='CURRENT_CANDIDATE_NOT_CONTROLLER_EFFECTIVE';x['controller_stage5_signoff']=None;x['stage6_formula_numeric_and_window_acceptance']='NOT_RUN_NOT_AUTHORIZED';x['new_factor_version_adopted']=False
  x['candidate_lineage']={'base_registry':str(BASE),'base_sha256':overlay['base_registry']['sha256'],'proposal_only':True,'prior_status':old,'no_author_formula_or_version_change':True}
  x['normalized_foundation_routes']={'catalog':str(HERE/'catalog.json'),'reader':str(HERE/'reader.py'),'source_tables':sorted({f.split('.')[0] for f in x.get('original_fields',[]) if '.' in f and f.split('.')[0] in table_names}),'scope':'currentcomplete typedfacts only;retain oldpurpose-specific asof/entity/time routes;not auto redirect legacyconsumers'}
  x['global_reusable_base_prerequisite']={'status':'ALL14_COMPLETE_BOUND_CATALOG_CANDIDATE_WAIT_CONTROLLER_STAGE5_OVERALL_SIGNOFF','catalog':str(HERE/'catalog.json'),'source_fields':303,'no_perfactor_recleaning':True,'controller_overall_signoff':None}
  applicable=['USE-GATE-08']
  if sid in patches:applicable.append('USE-GATE-01')
  if sid in moneyids:applicable.append('USE-GATE-02')
  disp=x.get('D_native_reader_disposition')
  if disp=='WAIT_HOLDINGS_CORE_PIT':applicable+=['USE-GATE-03','USE-GATE-09']
  if any(f.startswith('fundamentals.') for f in x.get('original_fields',[])):applicable.append('USE-GATE-04')
  if disp=='LOCAL_AUTHOR_USE_ISOLATION_WITH_NATIVE_FACTS_READY':applicable.append('USE-GATE-05')
  if any(f.startswith('actions.') for f in x.get('original_fields',[])) or x.get('future_return_use_gate'):applicable.append('USE-GATE-06')
  if x.get('RF_scope_if_any'):applicable.append('USE-GATE-07')
  x['stage5_use_gate_binding']={'catalog':str(HERE/'use_gates_effective_candidate.json'),'ids':sorted(set(applicable)),'conditional_gate_not_blanket_hold':True,'future_wealth_gate_does_not_block_unrelated_pure_input':True,'approved_assumed_clocks_preserved_original_scope':True}
  x['money_reference_guard']={'referenced':sid in moneyids,'reference_index_is_not_semantic_allowlist':True,'precedence':'source_id+role disposition > author/entity/clockholds > unitversion','contract':str(HERE/'money_contracts_candidate.json'),'no_existing_legacy_output_fault_claim':True}
  if sid in patches:
   p=patches[sid];b=binds[sid];conditions=x['stage6_required_validation_conditions'];legacy=conditions.get('explicit_input_bindings',[]);conditions['legacy_explicit_input_bindings_historical_not_executable']=legacy
   conditions['explicit_input_bindings']=[{'input_role':r['role'],'role_contract':r,'status':'CANDIDATE_SOURCE_ID_ROLE_CONTRACT_NOT_NUMERIC_PASS'} for r in p['role_bindings']]
   x['price_role_patch']={'disposition':p['disposition'],'role_bindings':p['role_bindings'],'price_fields':b['proposed_price_fields'],'required_conditions':b['required_conditions'],'legacy_symbol_bindings_superseded_only_here':True,'draft_source':str(B/'role_patch_application_draft.json'),'candidate_adoption_scope':'metadata only;not executedfactorinput','new_factor_version':False};rolechanges.append(sid)
   if sid=='OSAP:2026.10:Price':
    x['source_endpoint_policy']={'author_endpoint':'source monthly mthprc with retained mthprcdt','forbid':'unavailable target endpoint silently changed to previous day','allowed_distinction':'author-defined legitimate monthly price date is not automatically an invalidfallback','existing_assumed_clock':'retain signed model within approvedscope','candidate_field':'stocks.closeunadj'}
   if sid=='OSAP:2026.10:High52':
    x['source_window_policy']={'sequence':'daily adjusted P -> monthly last-nonmissing/max -> lag0..11 rowmax','requires_all_12_monthly_maxima':False,'source_partial_window_preserved':True,'never_borrow_Illiquidity_all12_rule':True,'P_candidate':'stocks.close','no_double_cfacpr':True,'joint_subexpression_not_raw_prc_field':True}
   if sid=='OSAP:2026.10:Illiquidity':x['source_window_policy']={'source_requires_all12':True,'daily_quantity_units_not_monthly_vol_div1e6':True,'historical_input_return_window_scoped_QA':'required;no unrelatedfuturelabel globalblock'}
   if sid in hold3:
    assert old==READY;x['numerical_validation_data_readiness_proposal']['status']=HELD;x.setdefault('original_definition_data_use_blockers',[]).append({'code':'LOCAL_PRICE_ROLE_'+p['disposition'],'evidence':str(B/'price_use_binding_overlay_draft.json'),'detail':b['required_conditions'],'not_global_price_hold':True});statuschanges.append({'source_id':sid,'old':old,'new':HELD,'reason':p['disposition']})
  if old!=READY:assert x['numerical_validation_data_readiness_proposal']['status']==old
  # Source identity, version, definition, original fields/cohorts and originalauthor holds stay exact.
  for key in ['source_id','concept_family','original_source_version','original_definition','original_fields','original_cohort','original_support_status','author_equivalence_and_remaining_requirements']:
   assert x.get(key)==original.get(key),(sid,key)
  x['numerical_validation_data_readiness_proposal']['stage6_can_start_now']=False
  newcounts[x['numerical_validation_data_readiness_proposal']['status']]+=1;rows.append(x)
 assert {x['source_id'] for x in rows}==set(ci) and len(rows)==len({x['source_id'] for x in rows})==1153 and {x['source_id'] for x in statuschanges}==hold3
 candidate_gates=copy.deepcopy(gates)
 for g in candidate_gates:
  g['source_gate_preserved']=True;g['candidate_adoption_status']='PENDING_CONTROLLER_USE_REGISTRY_SIGNOFF'
  if g['id']=='USE-GATE-09':g['current_resolution']={'status':'CURRENT_FINAL_G6_ACTIVE_QUALITY_BOUND_AND_TABLE_SCOPE_SIGNED','active_registry':str(G6/'active_quality_registry.json'),'receipt':str(M/'G6_holdings全表清洗中控验收_v1.json'),'historicalPIT_not_unlocked':True}
 atomic_json(HERE/'effective_data_use_registry_candidate.json',rows);atomic_json(HERE/'use_gates_effective_candidate.json',candidate_gates);atomic_json(HERE/'money_contracts_candidate.json',{'status':'CANDIDATE_METADATA_GUARDS_ONLY','routes':money_contract['routes'],'forbidden':money_contract['forbidden'],'no_new_production_money_adapter':True,'role_precedes_money':True,'125_reference_ids':sorted(moneyids)})
 atomic_json(HERE/'registry_changes.json',{'base':binding(BASE),'status_changes':statuschanges,'role_binding_changed_source_ids':rolechanges,'foundation_catalog_reference_changed_source_ids':[x['source_id'] for x in rows],'all_old_held_and_reference_status_retained':True,'old_counts':dict(oldcounts),'candidate_counts':dict(newcounts),'cohort_counts':dict(Counter(x['original_cohort'] for x in rows)),'source_ids_coverage':1153,'D_author_holds_retained':sum(x.get('D_native_reader_disposition')=='LOCAL_AUTHOR_USE_ISOLATION_WITH_NATIVE_FACTS_READY' for x in rows),'money_reference_ids':len(moneyids),'role_precedence_over_money':True,'stage6_opened':False,'controller_stage5_signoff':None})
 print('PASS1153',dict(newcounts),'status changes',len(statuschanges),'roles',len(rolechanges))
if __name__=='__main__':main()

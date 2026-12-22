from pathlib import Path
import json,hashlib,collections
from functools import lru_cache
O=Path(__file__).resolve().parent
R=O.parents[2]; S=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
@lru_cache(maxsize=64)
def load(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
reg=load(S/'effective_data_use_registry_candidate.json');specs=load(O/'numerical_specs.json');dest=load(O/'all1153_destinations.json');plan=load(O/'batch_plan.json');shared=load(O/'shared_acceptance_contract.json');gaps=load(O/'configuration_gap_ledger.json');variants=load(O/'qlib_variant_inventory.json')
checks=[]
def ck(name,condition):
 checks.append({'name':name,'pass':bool(condition)});assert condition,name
source={x['source_id']:x for x in reg};target={x['source_id']:x for x in specs};d={x['source_id']:x for x in dest};ready={k for k,x in source.items() if x['numerical_validation_data_readiness_proposal']['status'].startswith('PROPOSED_DATA_READY')}
ck('1153 unique exact IDs',len(dest)==len(d)==1153 and set(d)==set(source))
ck('533 unique exact ready IDs',len(specs)==len(target)==533 and set(target)==ready)
ck('620 excluded IDs untouched',len(set(source)-ready)==620 and all(d[k]['destination'].startswith('RETAIN') for k in set(source)-ready))
ck('795/358 original cohorts preserved',collections.Counter(x['original_cohort'] for x in dest)==collections.Counter(x['original_cohort'] for x in reg) and collections.Counter(x['original_cohort'] for x in dest)=={'candidate_795':795,'held_reference_358':358})
ck('all original versions and inherited blockers preserved',all(d[k]['original_source_version']==source[k]['original_source_version'] and d[k]['stage5_blockers']==source[k]['original_definition_data_use_blockers'] and d[k]['stage5_status']==source[k]['numerical_validation_data_readiness_proposal'] for k in source))
ck('all533 exact registry formula and field bindings',all(x['exact_formula']==source[k]['stage6_required_validation_conditions']['fixed_source_formula'] and x['required_fields']==source[k]['original_fields'] and x['field_units_roles_and_readers']['effective_readers']==source[k]['effective_readers'] for k,x in target.items()))
ck('all533 independently linked original card records',all(load(x['source_evidence']['path'])[x['source_evidence']['record_index']]==x['source_full_contract'] if isinstance(load(x['source_evidence']['path']),list) else load(x['source_evidence']['path'])['records'][x['source_evidence']['record_index']]==x['source_full_contract'] for x in specs))
ck('one batch destination per ready ID',collections.Counter(k for b in plan['batches'] for k in b['source_ids'])==collections.Counter(ready))
seen=set()
for batch in plan['batches']:
 ck('topological predecessors '+batch['batch'],set(batch['predecessors'])<=seen);seen.add(batch['batch'])
ck('all533 minimum/history/units/clock/oracle/frequency defined',all(x['minimum_history_source_rule'] is not None and x['input_units'] is not None and x['source_clock'] is not None and x['oracle']['method'] and x['window_unit'] and x['scoring_frequency_applicability'] for x in specs))
ck('all533 NOT_RUN and no controller self signoff',all(x['stage6_numerical_acceptance']=='NOT_RUN_THIS_TASK' for x in specs) and plan['controller_acceptance'] is None)
ck('all local gates have responsible owner and spec ledger equality',all(g['owner'] and g['missing_item'] and g['source_id'] in ready for g in gaps) and collections.Counter((g['source_id'],g['code']) for g in gaps)==collections.Counter((x['source_id'],g['code']) for x in specs for g in x['local_gates']))
ck('RSI frozen50/min15 no stale unresolved default',target['TALIB::RSI']['parameters_and_guards']['pinned_flat_output']==50 and target['TALIB::RSI']['minimum_history_source_rule']['minimum_input_bars_default']==15 and 'TA_DEFAULT_LOOKBACK_EVALUATION' not in [g['code'] for g in target['TALIB::RSI']['local_gates']])
ck('SMA default30/min30 plus specific adoption gap',target['TALIB::SMA']['minimum_history_source_rule']['minimum_input_bars_default']==30 and 'SMA_CANCELLATION_ADOPTION' in [g['code'] for g in target['TALIB::SMA']['local_gates']])
ck('path-dependent SAR and OBV not finite-window batch',all(target[k]['batch']=='G05' for k in ('TALIB::SAR','TALIB::OBV','TALIB::ZIGZAG')))
ck('450 Qlib exact variants retained',len(variants)==450 and collections.Counter(x['source_id'] for x in variants)==collections.Counter({x['source_id']:len(x['source_full_contract']['formula_variants']) for x in specs if x['source_id'].startswith('QLIB')}))
ck('High52 partial and Price legal endpoint boundaries retained','partial window' in target['OSAP:2026.10:High52']['explicit_boundary'] and 'mthprcdt' in target['OSAP:2026.10:Price']['explicit_boundary'])
ck('three stage5 newly held not reopened',all(not any(k.endswith(':'+s) for k in ready) for s in ['TrendFactor','DolVol','Illiquidity']))
ck('all input hashes current',all(sha(p)==v['sha256'] and Path(p).stat().st_size==v['bytes'] for p,v in load(O/'input_manifest.json')['files'].items()))
r=load(O/'native_review_receipt.json');ck('native review real tool receipt with scope only',r['status']=='completed' and r['result']['observed_models']==['claude-sonnet-5-5'] and len(r['result']['tool_trace'])==1 and r['result']['tool_trace'][0]['tool']=='Read' and r['result']['tool_trace'][0]['completed'] and not r['result']['tool_trace'][0]['is_error'])
out={'status':'PASS_METADATA_CONTRACT_ONLY','checks':checks,'check_count':len(checks),'real_factor_values_tested':0,'unresolved_config_ids':len({g['source_id'] for g in gaps}),'input_only_data_readiness_not_formula_acceptance':True}
(O/'independent_static_checks.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps(out,ensure_ascii=False,indent=2))

from pathlib import Path
import json,hashlib,collections
from read_specs import effective_specs,effective_batches,all1153_destinations
O=Path(__file__).resolve().parent
load=lambda p:json.loads(Path(p).read_text())
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
ov=load(O/'spec_overlay.json');base=Path(ov['base_path']);before=load(base/'numerical_specs.json');a={x['source_id']:x for x in before};after=effective_specs();b={x['source_id']:x for x in after};checks=[]
def ck(n,c):checks.append({'check':n,'pass':bool(c)});assert c,n
ck('533 source ID exact coverage',len(after)==len(b)==533 and set(a)==set(b))
ck('all1153 original destinations exactly reused',all1153_destinations()==load(base/'all1153_destinations.json') and len(all1153_destinations())==1153)
for f in ['source_id','concept_family','source_version','original_cohort','exact_formula','source_full_contract','stage5_data_ready','inherited_local_holds']:
 ck('immutable '+f,all(a[k][f]==b[k][f] for k in a))
ck('all original local gates retained as prefix',all(b[k]['local_gates'][:len(a[k]['local_gates'])]==a[k]['local_gates'] for k in a))
ck('all533 explicitly require execution registration',all(x['execution_registration_status']=='REQUIRED_NOT_VERIFIED_BY_THIS_METADATA_DELIVERY' and x['listed_local_gates_exhaustive'] is False for x in after))
ck('no false numerics pass',all(x['stage6_numerical_acceptance']=='NOT_RUN_THIS_TASK' for x in after))
r=b['OSAP:2026.10:ReturnSkew'];ck('ReturnSkew G01 -> G11',a[r['source_id']]['batch']=='G01' and r['batch']=='G11')
ck('ReturnSkew source rows vs valid count separated',r['minimum_history_source_rule']['source_row_filter'].startswith('ndays=pl.len()') and 'no source rule n_valid>=15' in r['minimum_history_source_rule']['effective_nonnull_returns'])
ck('ReturnSkew pin/default/missing gates explicit',{'RETURN_SKEW_POLARS_VERSION','RETURN_SKEW_MOMENT_MISSING_CONVENTIONS'}<={g['code'] for g in r['local_gates']} and r['moment_operator_contract']['bias'].startswith('DEFAULT_UNPINNED'))
at=b['JKP153:at_gr1'];ck('at_gr1 actual positive denominator/count guards',at['minimum_history_source_rule']['denominator_guard']=='lag>0' and '>12' in at['minimum_history_source_rule']['count_guard'])
ck('both D scalar oracles remain native mapping gated',all('FINANCIAL_NATIVE_SOURCE_MODEL_MAPPING' in {g['code'] for g in b[k]['local_gates']} and b[k]['accepted_artificial_source_branch_contract']['real_body_integrated'] is False for k in ['JKP153:at_gr1','OSAP:2026.10:AssetGrowth']))
p=effective_batches();ck('batch source assignment all533 unique',collections.Counter(k for x in p['batches'] for k in x['source_ids'])==collections.Counter(a.keys()))
ck('counts exactly sum533 and one skew reassignment',sum(x['count'] for x in p['batches'])==533 and [x['count'] for x in p['batches'] if x['batch']=='G01']==[0] and [x['count'] for x in p['batches'] if x['batch']=='G11']==[1])
seen=set()
for x in p['batches']:
 ck('batch topological '+x['batch'],set(x['predecessors'])<=seen);seen.add(x['batch'])
ck('source frequency enums no longer mistaken for concrete grid',all(x['input_frequency'] not in ['price','annual','quarterly','daily_monthly','regression_monthly'] for x in after))
e=load(O/'unresolved_text_evidence.json');ck('every scanned unresolved record gets review or accepted D contract',all('SOURCE_GUARD_MINOBS_REVIEW' in {g['code'] for g in b[x['source_id']]['local_gates']} or 'accepted_artificial_source_branch_contract' in b[x['source_id']] for x in e))
inputs=load(O/'input_manifest.json');ck('all input hashes bound',all(Path(k).stat().st_size==v['bytes'] and sha(k)==v['sha256'] for k,v in inputs['inputs'].items()))
ck('v1 all23 frozen output bytes unchanged',all((base/k).stat().st_size==v['bytes'] and sha(base/k)==v['sha256'] for k,v in inputs['v1_all_output_hashes_verified'].items()))
ck('no self signoff',ov['controller_acceptance'] is None and p['controller_acceptance'] is None)
report={'status':'PASS_TARGETED_METADATA_OVERLAY_ONLY','checks':checks,'check_count':len(checks),'real_factor_runs':0,'stage5_ready533_unchanged':True,'config_gates_not_exhaustive':True}
(O/'validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':report['status'],'checks':len(checks),'all_pass':all(c['pass'] for c in checks)},ensure_ascii=False))

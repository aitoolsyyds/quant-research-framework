from pathlib import Path
import json,hashlib,collections,csv
O=Path(__file__).resolve().parent;A=O.parent;R=A.parents[2]
def L(p):return json.loads(p.read_text())
x=L(O/'data_use_acceptance_proposal.json');a=L(A/'purpose_contracts.json');ids=[z['source_id'] for z in x];assert len(ids)==len(set(ids))==1153;assert set(ids)=={z['source_id'] for z in a};old={z['source_id']:z for z in a}
assert collections.Counter(z['cohort'] for z in x)=={'candidate_795':795,'held_reference_358':358}
for z in x:
 o=old[z['source_id']];assert z['source_version']==o['source_version'];assert z['frozen_support_status']==o['frozen_support_status'];assert [f['field'] for f in z['current_basis_inputs']]==o['original_actual_fields'];assert z['controller_acceptance'] is None;assert z['future_return_use']['conditional'] and z['future_return_use']['not_a_feature_precondition'];assert z['recipe_and_windows_stage6'].startswith('NOT_RUN');assert z['author_equivalence_requirements'];assert z['formula_inputs_exact']==o['original_required_symbols'];assert all(f['evidence'] or f['current_consumption']=='NO_SIGNED_COMPONENT_PURPOSE_RELEASE' for f in z['current_basis_inputs'])
for z in L(O/'input_manifest.json'):assert hashlib.sha256(Path(z['path']).read_bytes()).hexdigest()==z['sha256']
verified=0
for manifest in [A/'delivery_manifest.json',A/'rf_support/delivery_manifest.json']:
 for z in L(manifest)['files']:
  p=Path(z['path']);assert p.stat().st_size==z['bytes'];assert hashlib.sha256(p.read_bytes()).hexdigest()==z['sha256'];verified+=1
rows=list(csv.DictReader((O/'逐条用途去向.csv').open(encoding='utf-8-sig')));assert len(rows)==1153;assert {r['source_id'] for r in rows}==set(ids)
report={'status':'PASS_PROPOSAL_COVERAGE_BINDINGS_AND_SCOPE_ONLY','entries':1153,'candidate':795,'held_reference':358,'original_A_RF_frozen_files_unchanged':verified,'input_manifest_files':len(L(O/'input_manifest.json')),'D_entry_evidence_linked':sum(z['D_per_entry_evidence'] is not None for z in x),'all_controller_signatures_null':True,'all_original_versions_and_fields_preserved':True,'all_future_wealth_gates_conditional':True,'pending_increment_files_consumed':False,'formula_numeric_windows_not_tested':True,'real_factor_or_statistics_calculated':False,'overall_stage5_accepted':False}
(O/'validation_report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False))

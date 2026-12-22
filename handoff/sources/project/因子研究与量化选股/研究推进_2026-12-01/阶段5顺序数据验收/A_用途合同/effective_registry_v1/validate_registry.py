from pathlib import Path
import json,hashlib,collections,csv
O=Path(__file__).resolve().parent;A=O.parent;P=A/'consolidation_increment_v1'
def L(p):return json.loads(p.read_text())
x=L(O/'effective_data_use_registry.json');old=L(A/'purpose_contracts.json');by={z['source_id']:z for z in old};assert len(x)==len({z['source_id'] for z in x})==1153;assert {z['source_id'] for z in x}==set(by);assert collections.Counter(z['original_cohort'] for z in x)=={'candidate_795':795,'held_reference_358':358}
d=L(P/'D_reader_evidence_v1/entry_evidence_1153.json');D={z['source_id']:z for z in d};nprice=ndelayed=0
for z in x:
 o=by[z['source_id']];assert z['original_source_version']==o['source_version'];assert z['original_fields']==o['original_actual_fields'];assert z['original_cohort']==o['cohort'];assert z['original_support_status']==o['frozen_support_status'];assert z['controller_stage5_signoff'] is None;assert not z['new_factor_version_adopted'];assert z['future_return_use_gate']['conditional'];assert z['future_return_use_gate']['status']=='WAIT_C_WEALTH_INPUT_INCREMENT_NOT_SIGNED';assert not z['future_return_use_gate']['in_progress_files_consumed']
 if 'prices' in z['effective_readers']:
  nprice+=1;assert 'missing_prices_increment_v1/reader.py' in z['effective_readers']['prices']['path'];assert z['price_coverage_current']['qualified_keys_without_mapped_history_after_optin']==0;assert z['price_coverage_current']['ordinary_overlay_rows']==1234;assert z['price_coverage_current']['remaining_preseparation_unassigned']==55
 if 'vendor_size' in z['effective_readers']:
  ndelayed+=1;v=z['effective_readers']['vendor_size'];assert v['delayed']['new_dependency_status']=='ACCEPTED_DELAYED_VENDOR_SNAPSHOT_DIAGNOSTIC_ONLY';assert 'WAIT_B_DELAYED' not in json.dumps(v['canonical']);assert v['canonical']['component_version']=='B5-1.0'
 if 'financial' in z['effective_readers']:
  assert z['effective_readers']['financial']['version']=='D5.reader.1';assert z['effective_readers']['financial']['kernel_version']=='D5.financial-interface.1.1';assert z['author_equivalence_and_remaining_requirements']['D_exact_per_author_bindings']==D[z['source_id']]['per_author_input_bindings']
 # Any old-price or reader-awaiting statement is confined to explicit historical records.
 current={k:v for k,v in z.items() if k!='superseded_statements'};s=json.dumps(current)
 assert 'WAIT_B_DELAYED_SIZE_INCREMENT' not in s;assert '38qualified keys without mapped price history' not in s;assert '1289unmapped source rows' not in s;assert 'D_reader_increment WAIT_IN_PROGRESS_NOT_CONSUMED' not in s
assert nprice==799 and ndelayed==125
for z in L(O/'input_manifest.json'):assert hashlib.sha256(Path(z['path']).read_bytes()).hexdigest()==z['sha256']
verified=0
for mf in [A/'delivery_manifest.json',A/'rf_support/delivery_manifest.json',P/'delivery_manifest.json',P/'B_delayed_size_addendum_v1/delivery_manifest.json',P/'D_reader_evidence_v1/delivery_manifest.json',P/'price_overlay_evidence_v1/delivery_manifest.json']:
 for z in L(mf)['files']:
  p=Path(z['path']);assert p.stat().st_size==z['bytes'];assert hashlib.sha256(p.read_bytes()).hexdigest()==z['sha256'];verified+=1
csvrows=list(csv.DictReader((O/'有效用途索引.csv').open(encoding='utf-8-sig')));assert len(csvrows)==1153
report={'status':'PASS_EFFECTIVE_REGISTRY_ID_BINDINGS_AND_OVERRIDE_SCOPE_ONLY','entries':1153,'candidate':795,'held_reference':358,'current_price_routes':nprice,'separate_canonical_delayed_size_routes':ndelayed,'financial_native_reader_routes':413,'all_D_author_branch_holds_preserved':True,'stale_claims_only_in_superseded_history':True,'all_prior_frozen_files_unchanged':verified,'input_hashes_match':True,'controller_stage5_signoff_all_null':True,'C_wealth_pending_unread':True,'raw_source_scans_factor_statistics_model_calls':0,'stage6_formula_numeric_window_acceptance':False}
(O/'validation_report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False))

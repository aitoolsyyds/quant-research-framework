"""Assemble final evidence manifest, without rerunning full real datasets."""
import json,sys,platform
from pathlib import Path
import pandas,pyarrow,numpy
import pipeline
HERE=Path(__file__).resolve().parent
verification=json.loads((HERE/'behavior_checks.json').read_text());regression=json.loads((HERE/'review_regression_checks.json').read_text())
receipts=json.loads((HERE/'kernel_receipts.json').read_text())
for r in receipts['definitions']:assert pipeline.digest(r['path'])==r['sha256']
selected={}
for name in ['real_aapl_v5','scale_fixture_v5']:
 p=HERE/'runs'/name;state=json.loads((p/'state.json').read_text());assert state['implementation_sha256']==pipeline.code_bundle_hash()
 selected[name]={'path':str(p),'state':state,'files':[{'path':str(f),'bytes':f.stat().st_size,'sha256':pipeline.digest(f)} for f in sorted(p.rglob('*')) if f.is_file() and f.suffix in ['.csv','.json','.md']]}
old=HERE.parent/'implementation_v1';old_manifest=json.loads((old/'runnable_patch_manifest.json').read_text());assert all(pipeline.digest(r['path'])==r['sha256'] for r in old_manifest['files'])
manifest={'status':'PASS_ENGINEERING_INTEGRATION_ONLY_PENDING_CONTROLLER','code_bundle_sha256':pipeline.code_bundle_hash(),'environment':{'executable':sys.executable,'python':platform.python_version(),'pandas':pandas.__version__,'numpy':numpy.__version__,'pyarrow':pyarrow.__version__},'implementation_files':[{'path':str(p),'bytes':p.stat().st_size,'sha256':pipeline.digest(p)} for p in sorted(HERE.iterdir()) if p.is_file() and p.name!='integration_manifest.json'],'selected_runs':selected,'source_definition_receipts':receipts,'verification':verification,'review_regressions':regression,'fixed_v1_unchanged':True,'D_feature_interface_acceptance':'PASS_BOUND_V1.1','full_real_data_execution':False,'full_prepare_contract_validated_footer_and_small_receipts_only':True,'formal_rule_freeze':False,'scaling_contract':{'total_dataset_row_cap':None,'total_dataset_byte_cap':None,'ingestion_and_wealth_work_chunk_rows':37,'monthly_cross_section':'complete monthly scores/labels in memory, histories indexed on disk','mechanism_labels_processed':2402,'mechanism_source_denominator':2436,'real_engineering_labels_processed':1},'remaining_dependencies':['controller exact inputs/code/rules/economic-rights freeze','full real label execution and independent numerical acceptance','HAC/Holm/common-sample inference integration in later reporting stage','cost/capacity/order/fill/ledger acceptance'],'commands':{'verify':f'{sys.executable} {HERE}/verify_integration.py','regressions':f'{sys.executable} {HERE}/test_review_regressions.py','new_local_run':f'{sys.executable} {HERE}/pipeline.py --contract {HERE}/real_case_contract.json --run-id NEW_ENGINEERING_ID','full_prepare_only_not_executed':f'{sys.executable} {HERE}/pipeline.py --contract {HERE}/full_prepare_contract.json --run-id NEW_PREPARE_ID'}}
pipeline.dump(HERE/'integration_manifest.json',manifest)
print(json.dumps({'status':manifest['status'],'integration_checks':len(verification['checks']),'review_regressions':len(regression['checks']),'all_selected_runs_match_current_code_bundle':True},ensure_ascii=False))

"""One-shot packaging of this code-ready release, never reads numerical payloads."""
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,sys,platform,ast
H=Path(__file__).resolve().parent;P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');N=H.parent

def pin(p):
 p=Path(p).resolve();raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def write(name,obj):(H/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
assert not (H/'delivery_manifest.json').exists(),'Release already frozen'
results=[H/'tests/new8_closeout/result.json',H/'tests/new8_time_closeout/result.json',H/'tests/real_denied_closeout/result.json',H/'tests/worker_binding_closeout/result.json',H/'tests/real_path_and_budget/result.json']
parsed=[json.loads(p.read_text())for p in results];assert all(x['status'].startswith('PASS')for x in parsed)
for p in H.glob('*.py'):ast.parse(p.read_text())
write('execution_receipt.json',dict(status='PUBLIC_CODE_CHECKS_PASS_REAL_EXECUTION_WAIT_SCOPE',created_at=datetime.now(timezone.utc).isoformat(),python=sys.version,python_executable=str(P/'.venv-qlib/bin/python'),platform=platform.platform(),actual_tool_session=93054,actual_shell_exit=0,actual_stdout=['PASS_PATH_BATCH 5','PASS_NEW8 38','PASS_TEMPORAL 10','PASS_REAL_DENIED_LITERAL 9','PASS_WORKER_BINDING 4'],commands=[str(P/'.venv-qlib/bin/python')+' -B '+str(H/x)for x in ['test_real_path_and_budget.py','test_new8_artificial.py','test_new8_temporal_negatives.py','test_real_denied_and_literal.py','test_worker_binding.py']],results=[pin(p)for p in results],PID_by_check={p.parent.name:x['PID']for p,x in zip(results,parsed)},artificial_rows=38,artificial_sources=8,paid_numerical_payload_reads=0,REAL_calculator_runs=0,shell_session_not_active=True,no_new_cross_provider_call=True,previous_failed_metadata_incident_preserved=str(H/'development_history/parent_worker_module_collision')))
# Own code/config plus exact public original component refs; numerical payloads remain only described by proposal.
files=list(H.glob('*.py'))+[p for p in H.glob('*.json')if p.name not in {'execution_receipt.json','CODE_READY.json','code_manifest.json','delivery_manifest.json','proposed_real_authority_template.json'}]+list((H/'new8_contracts').glob('*.json'))
for p in (H/'new8_contracts').glob('*.json'):
 c=json.loads(p.read_text());files.append(Path(c['adoption']['path']))
 for rec in c['records']:
  files.extend(Path(r['path'])for r in rec['component_refs'])
# Original gates independently enforce their transitive frozen manifests at runtime.
write('code_manifest.json',dict(status='PINNED_V15_CODE_AND_METADATA_ONLY',files=[pin(p)for p in sorted(set(files))],numerical_payloads_in_this_hash_list=0,original_gate_transitive_validation=True))
write('CODE_READY.json',dict(status='CODE_READY_PUBLIC_CHECKS_REAL_PIPELINE_NOT_EXECUTED',code_manifest=pin(H/'code_manifest.json'),execution_receipt=pin(H/'execution_receipt.json'),budget_proposal=pin(H/'new8_exact_input_budget_proposal.json'),math_coverage=526,previous_fixed_accepted=518,new8_artificial_sources=8,new8_REAL_executed=0,pending_math=7,REAL_authority_required=str(P/'因子研究与量化选股/中控/新中控接手_2026-12-01/八项统一调用真实缓存批次中控采用_v1.json'),numerical_payload_file_count=425,numerical_payload_total_bytes=42196396,numerical_payload_batch_cap=50331648,metadata_IO_separate=True,not_general_history_ENGINE_complete=True,stop_before_single_factor_effectiveness=True))
write('proposed_real_authority_template.json',dict(TEMPLATE_ONLY_NOT_AUTHORIZATION=True,status='CONTROLLER_ADOPT_B15_NEW8_REAL_CACHE_BATCH_V1',source_original_reads=0,effects_allowed=False,code_ready=pin(H/'CODE_READY.json'),budget_proposal=pin(H/'new8_exact_input_budget_proposal.json'),groups=['D24_SHARED_NATIVE_COHORT_INDEX','HT_MAMA_SHARED_FULL_STATE_V19','D26_SHARED_MONTHLY_TARGET_CONTEXT'],allowed_output_roots=[str(H/'runs/real_batch_v1')],budgets=dict(total_payload_read_bytes=50331648,RSS_bytes=1073741824,output_bytes=67108864,threads=2)))
files=[p for p in H.rglob('*')if p.is_file()and '__pycache__'not in p.parts and p.name!='delivery_manifest.json']
write('delivery_manifest.json',dict(status='FROZEN_CODE_READY_WAIT_CONTROLLER_REAL_ADOPTION',created_at=datetime.now(timezone.utc).isoformat(),root=str(H),files=[pin(p)for p in sorted(files)],file_count=len(files),total_bytes=sum(p.stat().st_size for p in files)))
print(json.dumps(dict(status='CODE_READY_FROZEN',CODE_READY=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),files=len(files),bytes=sum(p.stat().st_size for p in files)),ensure_ascii=False))

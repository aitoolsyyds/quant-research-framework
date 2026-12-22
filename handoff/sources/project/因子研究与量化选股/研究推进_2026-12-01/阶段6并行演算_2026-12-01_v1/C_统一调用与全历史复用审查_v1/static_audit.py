"""Read saved code/contract snapshots only. No imports of B or data engines."""
from pathlib import Path
import ast,json,collections,hashlib,datetime
H=Path(__file__).resolve().parent;S=H/'read_snapshot'
def read(n):return json.loads((H/n).read_text())
metrics={};calls=[]
files=['api.py','worker.py','technical_adapter.py','stc_adapter.py','asset_adapter.py','cross_adapter.py','other_C81_adapter.py','osap_finance_adapter.py','tail_adapter.py']
for n in files:
 tree=ast.parse((S/n).read_text());metrics[n]={'functions':[(x.name,x.lineno,x.end_lineno)for x in ast.walk(tree)if isinstance(x,ast.FunctionDef)],'expected_output_name_refs':sum(isinstance(x,ast.Constant)and x.value=='expected_output'for x in ast.walk(tree))}
 for x in ast.walk(tree):
  if isinstance(x,ast.Call)and isinstance(x.func,ast.Attribute)and x.func.attr in ['calculate','evaluate','certified','compute','call','qlib_series','formulaic_series','calculate_real','point','source','project_endpoint']:
   calls.append(dict(file=n,line=x.lineno,call=ast.unparse(x.func)))
assert all(metrics[n]['expected_output_name_refs']==0 for n in files)
worker=(S/'worker.py').read_text().splitlines();dependency=next(i for i,x in enumerate(worker,1)if"for dependency in manifest['dependencies']:checked(dependency)"in x);guards=next(i for i,x in enumerate(worker,1)if'for r in routes:guards(r,rd)'in x);assert dependency<guards
reg=read('registry_summary.json');g=read('group_manifest_snapshots.json');assert reg['registry_pin']['sha256']==g['registry_sha256']
payload=[dict(group=x['group'],dependencies=x['payload_deps'])for x in g['input_manifests']if x['payload_deps']]
result=dict(status='PASS_STATIC_DYNAMIC_CALL_PATH_IDENTIFICATION_WITH_REQUIRED_ENGINE_GAPS',at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),B_imports=0,B_execution=0,paid_body_reads=0,source_count=reg['source_count'],registry_accepted_case_count=reg['accepted_sources'],route_count=len(reg['routes']),group_count=len(g['groups']),adapter_kernel_call_sites=calls,metrics=metrics,dependency_hash_before_guard=dict(dependency_line=dependency,guard_line=guards,payload_group_count=len(payload),groups=payload),interpretation='Static direct call paths support dynamic math, not exhaustive runtime/perturbation proof. expected_output used in tests/registration not runtime dispatch. Dependencies can still hash historical results/oracles.',not_stage6_or_full_history_acceptance=True)
(H/'static_audit_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in result.items()if k in ['status','B_imports','B_execution','paid_body_reads','source_count','registry_accepted_case_count','route_count','group_count']},ensure_ascii=False))

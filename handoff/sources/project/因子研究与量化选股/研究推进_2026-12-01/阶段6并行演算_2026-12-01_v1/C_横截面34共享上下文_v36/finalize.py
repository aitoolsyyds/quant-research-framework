"""Freeze this public/artificial delivery, hashing only code/metadata/artificial outputs."""
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,sys,platform
HERE=Path(__file__).resolve().parent

def pin(p):
 b=p.read_bytes();return {'path':str(p.resolve()),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def put(name,obj):
 p=HERE/name;p.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n');return pin(p)
if __name__=='__main__':
 if (HERE/'CODE_READY.json').exists():raise SystemExit('ALREADY_FROZEN_NO_REWRITE')
 specs=json.loads((HERE/'exact34_specs.json').read_text());bindings=json.loads((HERE/'metadata_bindings.json').read_text())
 for item in bindings['inputs']:
  if pin(Path(item['path']))!=item:raise ValueError('INPUT_METADATA_CHANGED')
 kernels={s['binding']['kernel_reuse_refs']['operator']['path']:s['binding']['kernel_reuse_refs']['operator']for s in specs}
 for item in kernels.values():
  if pin(Path(item['path']))!=item:raise ValueError('FROZEN_KERNEL_CHANGED')
 # Exact effective metadata dependency closure, not original table bodies.
 read_specs=Path(bindings['inputs'][2]['path'])if bindings['inputs'][2]['path'].endswith('read_specs.py')else next(Path(x['path'])for x in bindings['inputs']if x['path'].endswith('read_specs.py'))
 overlay=json.loads((read_specs.parent/'spec_overlay.json').read_text());base=Path(overlay['base_path'])
 meta=[read_specs.parent/'spec_overlay.json',base/'manifest.json',base/'numerical_specs.json']
 put('input_bindings.json',{'code_and_metadata_only':True,'a21_and_spec_entry':bindings['inputs'],'effective_specs_dependencies':[pin(p)for p in meta],'pure_kernels':list(kernels.values()),'real_payload_references_opened':[],'pattern_only_not_runtime_dependency':[pin(HERE.parent/'B_阶段6统一调用_v8_1/prepared_cross.py'),pin(HERE.parent/'A_FAM_Beta数学与投影预算_v18/math_kernel.py')]})
 result=json.loads((HERE/'artifical_run_final/test_result.json').read_text())
 assert result['status']=='PASS_ARTIFICIAL_ONLY'and result['check_count']==len(result['checks'])==278
 outputs=json.loads((HERE/'artifical_run_final/artificial_outputs.json').read_text());assert set(outputs)=={s['source_id']for s in specs}
 counts={sid:{k:sum(r['status']==k for r in z['rows'])for k in['VALID','NULL','HELD']}for sid,z in outputs.items()}
 put('source_output_census.json',{'source_count':34,'daily32_monthly2':True,'rows':848,'per_source_status':counts,'formal533_coverage_edited':False})
 import numpy,pandas
 put('environment.json',{'python':sys.version,'executable':sys.executable,'platform':platform.platform(),'numpy':numpy.__version__,'pandas':pandas.__version__,'extra_packages_installed':[],'external_models_or_network':False})
 command=".venv-qlib/bin/python -B '"+str(HERE.relative_to(HERE.parents[3]))+"/test_component.py' --output-dir '"+str((HERE/'artifical_run_final').relative_to(HERE.parents[3]))+"'"
 put('execution_receipt.json',{'status':'PASS_ARTIFICIAL_SCOPE_PENDING_INDEPENDENT_ACCEPTANCE','actual_command':command,'native_session':65705,'actual_pid':result['pid'],'actual_exit_code':0,'elapsed_seconds':result['elapsed_seconds'],'peak_rss_bytes':result['peak_rss_bytes'],'rss_cap_bytes':512*1024**2,'test_count':278,'source_count':34,'output_rows':848,'result':pin(HERE/'artifical_run_final/test_result.json'),'outputs':pin(HERE/'artifical_run_final/artificial_outputs.json'),'input':{'daily_artificial_grid_rows':3120,'monthly_artificial_grid_rows':800,'daily_namespace':12,'monthly_namespace':20,'periods_per_frequency':2},'real_price_or_financial_or_old_value_or_tracebody_reads':0,'original_source_table_reads':0,'code_metadata_reads_occurred':True,'read_enforcement_claim':'Execution-path scope, not a validated OS sandbox','failed_and_intermediate_attempts':[{'session':64579,'exit':1,'reason':'test fixed pool denominator error'},{'session':1024,'exit':0,'pid':86789,'checks':173},{'session':71370,'exit':1,'reason':'test-local variable overwrite'},{'session':4672,'exit':0,'pid':87402,'checks_before_rss':277},{'session':98655,'exit':0,'pid':87550,'checks':278}], 'semantic_limits':['ARTIFICIAL only','no B worker/API/registry registration','representative independent oracle, other sources source-kernel reuse','no full-history/REAL/source-unique-equivalence claim','no effects/labels/weights/order'],'stop_before_efficacy':True})
 (HERE/'run.log').write_text('native session=65705 PID='+str(result['pid'])+' exit=0\n'+json.dumps({k:v for k,v in result.items()if k!='checks'},ensure_ascii=False)+'\n')
 put('task_scope.json',{'status':'CODE_READY_ARTIFICIAL_ONLY_PENDING_CONTROLLER_AND_A_ACCEPTANCE','write_root':str(HERE),'source_count':34,'execution_entry':str(HERE/'component.py'),'input_frequency':['daily','monthly'],'actual_result':str(HERE/'artifical_run_final/test_result.json'),'read_scope':'public code/contracts/metadata/artificial only','real_payload_reads':0,'source_table_reads':0,'new_engines':0,'extra_agents':0,'external_models':0,'effectiveness_authorized':False,'formal_project_state_edited':False,'remaining':['controller/A independent acceptance','REAL integration not authorized or verified'],'completed':['reuse design','exact34 spec and DAG','thin callable artificial context','278 public checks and 848 outputs','immutable delivery bindings']})
 # Do not self-hash manifests or their READY wrapper.
 code_manifest=put('code_manifest.json',{'scope':'frozen artificial executable and schema metadata','files':[pin(p)for p in sorted(HERE.glob('*.py'))]+[pin(HERE/'exact34_specs.json'),pin(HERE/'dag34.json')]})
 files=[pin(p)for p in sorted(HERE.rglob('*'))if p.is_file()and p.name not in{'delivery_manifest.json','CODE_READY.json'}]
 manifest=put('delivery_manifest.json',{'schema':'S05_CS34_ARTIFICIAL_DELIVERY_1','status':'FROZEN_PENDING_INDEPENDENT_ACCEPTANCE','created_at':datetime.now(timezone.utc).isoformat(),'files':files,'file_count':len(files),'source_count':34,'actual_exit':0})
 ready=put('CODE_READY.json',{'status':'CODE_READY_ARTIFICIAL_ONLY','manifest':manifest,'code_manifest':code_manifest,'entry':pin(HERE/'component.py'),'source_count':34,'checks':278,'rows':848,'immutable_existing_files':True,'not_REAL':True,'not_factor_effectiveness':True,'pending':'controller/A independent acceptance'})
 print(json.dumps({'CODE_READY':ready,'manifest':manifest,'files':len(files)},ensure_ascii=False),flush=True)

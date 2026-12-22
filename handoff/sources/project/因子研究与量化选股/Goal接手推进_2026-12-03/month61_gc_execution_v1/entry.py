import os,sys,importlib.util
from gc_common import *
from assemble import assemble
phase,scope=sys.argv[1:];need(phase in['compute','check'],'EXACT_PHASE');node,old=job(scope);a=node['attempt'];folder=STATE/'attempts'/scope/f'{phase}-{a:03d}';out=output(scope)
need(os.environ['PIPELINE_TASK_ID']==scope and os.environ['PIPELINE_TASK_IDENTITY']==node['identity']and Path(os.environ['PIPELINE_RECEIPT'])==folder/'receipt.json','NEW_RUNTIME_ENV')
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
launch=doc(folder/'worker_launched.json');command=node['task']['command'if phase=='compute'else'check_command'];need(launch['pid']==os.getpgrp()and launch['argv_sha256']==digest(command)and process_identity(launch['pid'])==(launch['pgid'],launch['start_identity']),'LIVE_RUNTIME_WORKER')
save(folder/'RUNTIME_LOGICAL_BRIDGE.json',dict(runtime_task_identity=node['identity'],logical_task_identity=old['identity'],logical_scope=scope,logical_output_scope_before=pin(out/'scope.json')if(out/'scope.json').exists()else None,actual_adapter_pid=os.getpid(),actual_adapter_identity=process_identity(os.getpid()),actual_worker_launch=pin(folder/'worker_launched.json'),actual_command=command,runtime_node=pin(H/'nodes'/(scope+'.json')),code_release=pin(H/'CODE_RELEASE.json'),legacy_scheduler_status_changed=False))
s=importlib.util.spec_from_file_location('_generic_verified_month61_gc_patch',CAND/'lifecycle.py');lifecycle=importlib.util.module_from_spec(s);s.loader.exec_module(lifecycle)
exec(compile(assemble(scope),str(H/'entry.py')+':explicit_runtime_logical_gc','exec'),dict(__file__=str(H/'entry.py'),__name__='__owned_gc_native__',RUNTIME_NODE=node,lifecycle=lifecycle))

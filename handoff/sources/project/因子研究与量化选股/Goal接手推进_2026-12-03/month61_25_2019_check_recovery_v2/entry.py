import os,sys
from recovery_context_v2 import *
assert sys.argv[1:]==['check',ID],'CHECK_ONLY_NO_COMPUTE'
p=doc(H/'PLAN.json');node=doc(H/'NODE.json');source_gc()
for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
retained_compute();f=STATE/'attempts'/ID/'check-003';assert os.environ['PIPELINE_TASK_ID']==ID and os.environ['PIPELINE_TASK_IDENTITY']==node['identity']and os.environ['PIPELINE_ATTEMPT']=='3'and os.environ['PIPELINE_RUN_MODE']=='fresh'and Path(os.environ['PIPELINE_RECEIPT'])==f/'receipt.json'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
l=doc(f/'worker_launched.json');assert l['argv_sha256']==digest(node['task']['check_command'])and process_identity(l['pid'])==(l['pgid'],l['start_identity'])and l['pid']==os.getpgrp()
save(f/'RUNTIME_LOGICAL_BRIDGE.json',dict(runtime_task_identity=node['identity'],logical_task_identity=node['logical_task_identity'],logical_scope=ID,actual_adapter_pid=os.getpid(),actual_adapter_identity=process_identity(os.getpid()),actual_worker_launch=pin(f/'worker_launched.json'),actual_command=node['task']['check_command'],runtime_node=pin(H/'NODE.json'),code_release=pin(H/'CODE_RELEASE.json'),retained_compute=p['compute_exit'],settled_compute=1,check_attempt=3,legacy_scheduler_status_changed=False))
exec(assembled(),dict(__file__=str(H/'entry.py'),__name__='__check_only_recovery__',RUNTIME_NODE=node))

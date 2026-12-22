import os,sys
from checkpoint_context_v1 import *
phase,scope=sys.argv[1:];assert phase in['compute','check']and scope==ID
p=doc(H/'PLAN.json');node,old=job(ID)
for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
orphan_proof();f=STATE/'attempts'/ID/f'{phase}-002';assert os.environ['PIPELINE_TASK_ID']==ID and os.environ['PIPELINE_TASK_IDENTITY']==node['identity']and os.environ['PIPELINE_ATTEMPT']=='2'and os.environ['PIPELINE_RUN_MODE']=='checkpoint'and Path(os.environ['PIPELINE_RECEIPT'])==f/'receipt.json'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
l=doc(f/'worker_launched.json');command=node['task']['command'if phase=='compute'else'check_command'];assert l['argv_sha256']==digest(command)and process_identity(l['pid'])==(l['pgid'],l['start_identity'])and l['pid']==os.getpgrp()
save(f/'RUNTIME_LOGICAL_BRIDGE.json',dict(runtime_task_identity=node['identity'],logical_task_identity=old['identity'],logical_scope=ID,actual_adapter_pid=os.getpid(),actual_adapter_identity=process_identity(os.getpid()),actual_worker_launch=pin(f/'worker_launched.json'),actual_command=command,runtime_node=pin(H/'nodes'/(ID+'.json')),code_release=pin(H/'CODE_RELEASE.json'),legacy_scheduler_status_changed=False,old_orphan_binding=pin(H/'CHECKPOINT_RETAINED.json')))
lifecycle=load(CAND/'lifecycle.py','_accepted_month_gc_lifecycle');exec(assembled(),dict(__file__=str(H/'entry.py'),__name__='__checkpoint_native__',RUNTIME_NODE=node,lifecycle=lifecycle))

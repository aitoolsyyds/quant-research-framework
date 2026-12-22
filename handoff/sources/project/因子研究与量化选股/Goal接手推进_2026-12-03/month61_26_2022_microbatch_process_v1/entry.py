import os,sys
from micro_context import *
phase,scope=sys.argv[1:];assert phase in ['compute','check']and scope==ID;index=int(os.environ['PIPELINE_ATTEMPT']);metadata();node,old=job(ID,index);folder=STATE/'attempts'/ID/f'{phase}-{index:03d}'
assert os.environ['PIPELINE_TASK_ID']==ID and os.environ['PIPELINE_TASK_IDENTITY']==node['identity']and os.environ['PIPELINE_RUN_MODE']=='checkpoint'and Path(os.environ['PIPELINE_RECEIPT'])==folder/'receipt.json'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
launch=doc(folder/'worker_launched.json');command=node['task']['command'if phase=='compute'else'check_command'];assert launch['argv_sha256']==digest(command)and process_identity(launch['pid'])==(launch['pgid'],launch['start_identity'])and launch['pid']==os.getpgrp()
save(folder/'RUNTIME_LOGICAL_BRIDGE.json',dict(runtime_task_identity=node['identity'],logical_task_identity=old['identity'],logical_scope=ID,actual_adapter_pid=os.getpid(),actual_adapter_identity=process_identity(os.getpid()),actual_worker_launch=pin(folder/'worker_launched.json'),actual_command=command,runtime_node=pin(node_file(index)),code_release=pin(H/'CODE_RELEASE.json'),legacy_scheduler_status_changed=False,original_failures=pin(H/'INITIAL_RETAINED.json')))
lifecycle=load(CAND/'lifecycle.py','_unchanged_gc');observation=load(G/'month61_26_2010_checkpoint_observation_v1/observation.py','_unchanged_scalar_observation');segment=load(H/'segment.py','_private_microbatch_lifetime')
exec(assembled(index),dict(__file__=str(H/'entry.py'),__name__='__owned_microbatch_native__',RUNTIME_NODE=node,lifecycle=lifecycle,observation=observation,segment=segment,OBSERVATION_LOG=OUT/'producer_attempts'/f'{index:03d}'/'OBSERVATION_STAGES.jsonl',PRIVATE_CODE_RELEASE=pin(H/'CODE_RELEASE.json')))

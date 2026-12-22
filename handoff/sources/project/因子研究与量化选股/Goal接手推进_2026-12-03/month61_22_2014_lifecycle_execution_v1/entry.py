"""Actual worker identity is NEW. Original annual kernel receives explicit logical env."""
import os,sys,importlib.util
from recovery_common import *
from assemble import assemble
phase,scope=sys.argv[1:];need(scope==ID and phase in['compute','check'],'EXACT_RECOVERY_SCOPE');node,old=verify()
folder=STATE/'attempts'/ID/f'{phase}-002';need(Path(os.environ['PIPELINE_RECEIPT'])==folder/'receipt.json'and os.environ['PIPELINE_TASK_IDENTITY']==node['identity'],'ACTUAL_NEW_RUNTIME_ENV')
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
launch=doc(folder/'worker_launched.json');command=node['task']['command'if phase=='compute'else'check_command']
need(launch['pid']==os.getpgrp()and launch['argv_sha256']==digest(command)and process_identity(launch['pid'])==(launch['pgid'],launch['start_identity']),'ACTUAL_WORKER_GROUP_AND_NEW_COMMAND')
save(folder/'RUNTIME_LOGICAL_BRIDGE.json',dict(runtime_task_identity=node['identity'],logical_task_identity=old['identity'],logical_output_scope=pin(OUT/'scope.json'),actual_adapter_pid=os.getpid(),actual_adapter_identity=process_identity(os.getpid()),actual_worker_launch=pin(folder/'worker_launched.json'),actual_command=command,runtime_node=pin(H/'RECOVERY_NODE.json'),execution_release=pin(H/'RELEASE.json'),legacy_scheduler_status_changed=False,bridge='ONLY_INTERNAL_ANNUAL_ENV_LOGICAL_IDENTITY;OS_ENV_REMAINS_NEW_RUNTIME'))
s=importlib.util.spec_from_file_location('_explicit_month61_lifecycle_candidate',CAND/'lifecycle.py');lifecycle=importlib.util.module_from_spec(s);s.loader.exec_module(lifecycle)
exec(compile(assemble(),str(H/'entry.py')+':OLD_ENTRY_CHECKPOINT2_LIFECYCLE','exec'),dict(__name__='__recovery_owned_entry__',__file__=str(H/'entry.py'),RECOVERY_NODE=node,lifecycle=lifecycle))

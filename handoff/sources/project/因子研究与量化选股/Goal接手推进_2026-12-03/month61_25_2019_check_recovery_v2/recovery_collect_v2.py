"""Original compute/full product/oracle assertions plus separately bound check003 native."""
from types import FunctionType
from recovery_context_v2 import *

def check_proof(scope):
 assert scope==ID;node=doc(H/'NODE.json');p=doc(H/'PLAN.json');f=STATE/'attempts'/ID/'check-003';e,l,ad,c,b=[doc(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']]
 assert e['native_exit']==e['supervisor_exit']==c['native_exit']==0 and e['reason']is None and e['attempt']==3 and e['mode']=='fresh'and e['phase']=='check'and e['sqlite_written']is False
 for k in ['pid','pgid','start_identity','claim_token','argv_sha256']:assert ad[k]==c[k]==l[k]
 assert e['adapter_pid']==e['pid']==ad['adapter_pid']==b['actual_adapter_pid']and e['adapter_start_identity']==ad['adapter_start_identity']and e['supervisor_pgid']==l['pgid']and e['supervisor_start_identity']==l['start_identity']
 assert b['actual_adapter_identity']==[l['pgid'],ad['adapter_start_identity']]and b['runtime_node']==pin(H/'NODE.json')and b['code_release']==pin(H/'CODE_RELEASE.json')and b['runtime_task_identity']==node['identity']and b['logical_task_identity']==node['logical_task_identity']and b['actual_command']==node['task']['check_command']and l['argv_sha256']==digest(node['task']['check_command'])
 assert e['claim_token']==l['claim_token']and e['supervisor_pid']==l['pid']and b['actual_worker_launch']==pin(f/'worker_launched.json')and b['logical_scope']==scope
 assert b['retained_compute']==p['compute_exit']and b['settled_compute']==1 and b['check_attempt']==3 and b['legacy_scheduler_status_changed']is False and e['peak_group_rss_sampled']<=node['check_resource']['rss_bytes']
 return [pin(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']]

def collect():
 sys.path.insert(0,str(GC));original=load(GC/'collect.py','_frozen_gc_full_assertions_reuse');text=(GC/'collect.py').read_text();fn=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='collect_scope');source=ast.get_source_segment(text,fn)
 changes={"control=H/'native_runs'/scope":"control=RECOVERY_CONTROL", "for phase in ['compute','check']:":"for phase in ['compute']:", "policy=doc(checked(old['execution_scope']))":"evidence.extend(NEW_CHECK_PROOF(scope))\n policy=doc(checked(old['execution_scope']))", "f'check-{a:03d}/receipt.json'":"'check-003/receipt.json'"}
 for old,new in changes.items():assert source.count(old)==1,old;source=source.replace(old,new)
 ns=vars(original)|dict(RECOVERY_CONTROL=H/'control',NEW_CHECK_PROOF=check_proof);exec(compile(source,str(GC/'collect.py')+':compute001_plus_separate_check003','exec'),ns);proof=ns['collect_scope'](ID)
 assert proof['eligible'];proof['status']='RETAINED_GC_COMPUTE001_NEW_CHECK003_ORIGINAL_FULL_ASSERTIONS_PASSED_WAIT_ROOT';proof['check_recovery_node']=pin(H/'NODE.json');proof['check_recovery_code_release']=pin(H/'CODE_RELEASE.json');proof['check_attempt']=3;proof['retained_compute_attempt']=1;proof['old_check_failed_preserved']=doc(H/'PLAN.json')['failed_check_exit'];return proof

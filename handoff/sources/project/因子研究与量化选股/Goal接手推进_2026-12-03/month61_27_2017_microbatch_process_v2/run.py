"""Serial original-native one-part checkpoints; first stops after one, continue restores accepted parts."""
from micro_context import *
import fcntl,signal,copy

def receipt_limits(e,node,phase):
 assert e['phase']==phase and type(e['native_exit'])is int and type(e['supervisor_exit'])is int and type(e['peak_group_rss_sampled'])is int and 0<=e['peak_group_rss_sampled']<=node['work_resource'if phase=='compute'else'check_resource']['rss_bytes'],'EXACT_PHASE_EXIT_TYPE_AND_RSS_CAP'

def native(index,phase):
 f=STATE/'attempts'/ID/f'{phase}-{index:03d}';e,l,ad,c,b=[doc(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']];node,old=job(ID,index)
 receipt_limits(e,node,phase)
 assert e['native_exit']==e['supervisor_exit']==c['native_exit']==0 and e['reason']is None and e['mode']=='checkpoint'and e['attempt']==index and e['sqlite_written']is False
 for k in ['adapter_pid','claim_token','argv_sha256','pgid','pid','start_identity']:assert ad[k]==c[k]
 assert e['pid']==e['adapter_pid']==ad['adapter_pid']==b['actual_adapter_pid']and e['claim_token']==l['claim_token']==ad['claim_token']and e['adapter_start_identity']==ad['adapter_start_identity']and e['supervisor_pgid']==l['pgid']and e['supervisor_start_identity']==l['start_identity']
 assert ad['pid']==l['pid'] and ad['start_identity']==l['start_identity'] and b['actual_adapter_identity']==[l['pgid'],ad['adapter_start_identity']] and b['actual_worker_launch']==pin(f/'worker_launched.json') and b['logical_scope']==ID and b['legacy_scheduler_status_changed']is False
 assert b['runtime_task_identity']==node['identity']and b['logical_task_identity']==old['identity']and b['runtime_node']==pin(node_file(index))and b['code_release']==code_ref(index)and b['actual_command']==node['task']['command'if phase=='compute'else'check_command']and l['argv_sha256']==digest(b['actual_command'])
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity,group_rss
 load(H/'identity_guard.py','_accepted_actual_identity_guard').gone(e,process_identity,group_rss())
 return e,[pin(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']]

def verify_segment(index):
 p=doc(H/'PLAN.json');row=next(x for x in p['segments']if x['index']==index);node,old=job(ID,index);e,proofs=native(index,'compute');folder=OUT/'producer_attempts'/f'{index:03d}';partial=folder/'SEGMENT_READY.json';full=folder/'RESULT_READY.json';assert partial.exists()!=full.exists();ready=doc(partial if partial.exists()else full);binding=doc(folder/'SEGMENT_SOURCE_BINDING.json');life=doc(folder/'LIFECYCLE_BOUNDARY_EVENTS.json')
 assert binding['runtime_identity']==node['identity']and binding['logical_identity']==old['identity']and binding['code_release']==code_ref(index)and binding['segment']['max_new_original_parts']==1 and all(x['reverse_ast_exact']for x in binding['segment']['proofs'])
 assert sum(x['keys']for x in binding['segment']['before'])==row['retained_keys']and len(binding['segment']['before'])==row['before_parts'];note=ready['input_io'];assert note['pid']==e['pid']and note['counts']['new_keys']==row['new_keys']and note['counts'].get('skipped_existing_keys',0)==row['retained_keys']and len(life['events'])==note['counts']['engine_native_calls']and all(x['completed']for x in life['events'])and life['patch']['lifecycle_patch_sha256']==pin(CAND/'lifecycle.py')['sha256']
 commit=pin(OUT/'baseline'/row['part']/'commit.json');record=doc(commit['path']);assert record['keys']==row['new_keys']and record['part']==row['part']and record['complete_wire_match']is True and record['identity']==note['identity']
 for ref in list(record['files'].values())+record['coordinate_pins']:checked(ref)
 if partial.exists():assert ready['status']=='PARTIAL_COMPUTE_NOT_FULL_SCOPE_READY'and ready['pid']==e['pid']and ready['full_scope_complete']is False and ready['formal_credit']==0 and ready['new_commits']==[dict(part=row['part'],keys=record['keys'],commit=commit,identity=record['identity'])]and len(ready['commits'])==row['before_parts']+1
 else:assert index==p['segments'][-1]['index']and ready['key_count']==27816 and len(ready['commits'])==p['total_parts']
 return dict(status='ACTUAL_ONE_ORIGINAL_PART_NATIVE0_FULL_SCOPE_READY'if full.exists()else'ACTUAL_ONE_ORIGINAL_PART_NATIVE0_PARTIAL_ONLY',scope=ID,index=index,part=row['part'],pid=e['pid'],native=proofs,ready=pin(partial if partial.exists()else full),source_binding=pin(folder/'SEGMENT_SOURCE_BINDING.json'),lifecycle=pin(folder/'LIFECYCLE_BOUNDARY_EVENTS.json'),observation=pin(folder/'OBSERVATION_STAGES.jsonl'),new_commit=commit,new_keys=row['new_keys'],initial_reused_keys=3843,full_scope_complete=full.exists(),formal_credit=0)

def supervisor(index,control):
 m=load(PIPE/'tech265_capacity_native_run_v1/run_once.py',f'_original_microbatch_supervisor_{index}');m.ID=ID;m.ATTEMPT=index;m.HERE=control
 raw=(PIPE/'tech265_capacity_native_run_v1/run_once.py').read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(raw,fn);assert text.count('"fresh"')==2;exec(compile(text.replace('"fresh"',"'checkpoint'"),'<original_phase_real_checkpoint_mode>','exec'),vars(m))
 budget=load(H/'micro_budget.py','_single_logical_compute_budget');original_spawn=m.spawn;node,_=job(ID,index)
 def bounded_spawn(*args,**kw):
  before=None
  if args[2]=='compute':before=budget.account(index);save(control/'COMPUTE_BUDGET_BEFORE.json',before)
  worker=original_spawn(*args,**kw)
  if before is not None:budget.tighten(worker,node['task']['timeout_seconds'],before['remaining_seconds'])
  return worker
 m.spawn=bounded_spawn;return m

def compute_one(index):
 p=metadata();row=next(x for x in p['segments']if x['index']==index);accepted=H/'accepted'/f'{index:03d}.json'
 if accepted.exists():proof=verify_segment(index);assert proof==doc(accepted);return proof
 assert not(STATE/'attempts'/ID/f'compute-{index:03d}').exists()and not(OUT/'producer_attempts'/f'{index:03d}').exists(),'PARTIAL_OR_FAILED_ATTEMPT_NO_RETRY'
 segment=load(H/'segment.py','_current_prefix_reader');before=segment.existing(OUT,doc(OUT/'plan.json'));assert len(before)==row['before_parts']and sum(x['keys']for x in before)==row['retained_keys'],'EXACT_NEW_STAGE_START_PREFIX'
 control=H/'native_runs'/f'a{index:03d}';control.mkdir(parents=True);m=supervisor(index,control);node,_=job(ID,index)
 for sig in [signal.SIGINT,signal.SIGHUP,signal.SIGTERM]:signal.signal(sig,m.stop)
 with(control/'compute.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  try:m.phase(STATE,node,'compute',lease.fileno())
  finally:
   budget=load(H/'micro_budget.py','_actual_budget_after_compute');after=budget.account(index+1,require_remaining=False);save(control/'COMPUTE_BUDGET_AFTER.json',after)
 assert after['charged_seconds']<=after['total_seconds'],'ACTUAL_AGGREGATE_BUDGET_EXCEEDED_NO_ACCEPTANCE'
 proof=verify_segment(index);save(accepted,proof);return proof

def full_collect(index,groups):
 node,old=job(ID,index);control=H/'native_runs'/f'a{index:03d}';m=supervisor(index,control)
 assert groups[-1]['full_scope_complete']and len(groups)==len(doc(H/'PLAN.json')['segments'])
 assert not(STATE/'attempts'/ID/f'check-{index:03d}').exists(),'CHECK_ATTEMPT_NO_RETRY'
 with(control/'check.lock').open('x')as lease:fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,'check',lease.fileno())
 native(index,'check');save(H/'native_runs'/ID/'TERMINAL.json',dict(status='NATIVE_COMPUTE_CHECK0_PENDING_ROOT_GC_ADOPTION',scope=ID,official_write=False))
 sys.path.insert(0,str(GC));collector=load(GC/'collect.py','_original_final_full_collector');fn=next(n for n in ast.parse((GC/'collect.py').read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='collect_scope');text=ast.get_source_segment((GC/'collect.py').read_text(),fn);target="H/'nodes'/(scope+'.json')";assert text.count(target)==2;text=text.replace(target,'FINAL_NODE_FILE');oldclause="need(doc(OLD/(scope+'.native_run/COMPUTE_WAIT.json'))['native_exit']==-15,'OLD_FAILURE_PRESERVED')";assert text.count(oldclause)==1;text=text.replace(oldclause,'VERIFY_ORIGINAL_FAILURES()');ns=vars(collector)|dict(H=H,job=lambda s:job(s,index),FINAL_NODE_FILE=node_file(index),VERIFY_ORIGINAL_FAILURES=failures);exec(compile(text,'<original_full_collector_segmented_provenance>','exec'),ns);proof=ns['collect_scope'](ID);assert proof['eligible'];proof.update(initial_retained_keys=3843,segmented_new_keys=23973,segments=groups,original_failed_prefixes=pin(H/'INITIAL_RETAINED.json'),all_prior_segment_actual_exits_verified=True);budget=load(H/'micro_budget.py','_final_logical_compute_budget');account=budget.account(index+1,require_remaining=False);assert account['charged_seconds']<=account['total_seconds'];proof['logical_compute_budget']=account;proof['check_budget_separate_seconds']=node['task']['timeout_seconds'];save(H/'VERIFIED_RECOVERY.json',proof);return proof

def preflight():
 p=metadata()
 for index in range(2,10):assert verify_segment(index)==doc(H/'accepted'/f'{index:03d}.json')
 segment=load(H/'segment.py','_v2_current_prefix');before=segment.existing(OUT,doc(OUT/'plan.json'));row=next(x for x in p['segments']if x['index']==10);assert len(before)==row['before_parts']and sum(x['keys']for x in before)==row['retained_keys']
 for row in p['segments'][8:]:job(ID,row['index']);assembled(row['index']);assert not(STATE/'attempts'/ID/f'compute-{row["index"]:03d}').exists()
 return dict(status='EXACT_PRIOR8_REUSED_IDENTITY_GUARD_PREFLIGHT_NO_FACTOR',scope=ID,prior_segments=8,new_segments=6,retained_keys=sum(x['keys']for x in before))

def main():
 assert sys.argv[1:]in [['preflight'],['first'],['continue']];mode=sys.argv[1]
 if mode=='preflight':print(json.dumps(preflight()));return
 p=metadata();(H/'accepted').mkdir(exist_ok=True);(H/'native_runs'/ID).mkdir(parents=True,exist_ok=True)
 with(GC/'scope_leases'/(ID+'.lock')).open('a')as scopelease:
  fcntl.flock(scopelease,fcntl.LOCK_EX|fcntl.LOCK_NB);sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
  attempt=H/'attempts'/f'{time.time_ns()}_{os.getpid()}';attempt.mkdir(parents=True);save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.argv),release=pin(H/'RELEASE.json'),mode=mode));groups=[]
  try:
   for row in p['segments'][:1]if mode=='first'else p['segments']:groups.append(compute_one(row['index']))
   if mode=='first':save(attempt/'TERMINAL.json',dict(status='FIRST_ONE_PART_ACCEPTED_WAIT_ROOT_NOT_FULL_SCOPE',groups=groups,formal_credit=0))
   else:full_collect(p['segments'][-1]['index'],groups);save(attempt/'TERMINAL.json',dict(status='FULL_ORIGINAL_CHECK_WAIT_ROOT_NO_POST',formal_credit=0))
  except BaseException as exc:save(attempt/'FAILED.json',dict(status='REAL_FAILURE_PRESERVED_NO_AUTO_RETRY',error=repr(exc),groups=groups,formal_credit=0));raise
if __name__=='__main__':
 import time
 main()

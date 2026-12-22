"""One-shot bound owner exit -> frozen fullcollect -> actual check0 -> stop. No post/adoption."""
from pathlib import Path
import importlib.util,json,sys,time,os,subprocess,fcntl
H=Path(__file__).absolute().parent;G=H.parent;Q=G/'cross26_2011_remaining_segments_v1';FROOT=G/'cross26_composite_adoption_candidate_v1';V=G/'cross26_block_continuation_candidate_v6'
sys.path.insert(0,str(V));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'))
from adapter import pin,checked
from pair_validation import doc,need
from execution import full_scope_output_budget
from processes import process_identity

def save(p,r):
 with p.open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
 return pin(p)

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def owner_identity(expected,current):
 if current is None:return False
 need(list(current)==expected['identity'],'OWNER_PID_REUSED');return True

def terminal_contract(binding,started,release,queue,terminal,done):
 need(started['pid']==binding['owner']['pid'] and started['identity']==binding['owner']['identity'] and started['root_execution_release']==binding['remaining_release'],'EXACT_OWNER_START_AND_ROOT_RELEASE')
 names=[j['id']for j in queue['jobs']]
 need(len(names)==8 and release['allowed_segments']==names and release['driver_release']==pin(Q/'RELEASE.json') and release['queue']==pin(Q/'QUEUE.json'),'ALL_EIGHT_ORIGINAL_SELECTED_SEGMENTS')
 need(terminal['status']=='ROOT_SELECTED_SEGMENTS_NATIVE_CHECKED_NOT_FULL_YEAR_OR_POST' and terminal['full_year_checked'] is False and terminal['formal_credit']==0 and len(terminal['completed'])==8,'ACTUAL_EIGHT_SEGMENT_TERMINAL')
 need(len(done)==8 and terminal['completed']==[d['validated_group']for d in done] and all(d['status']=='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE'for d in done),'EXACT_TERMINAL_COMPLETED_PROOFS')
 adoption=doc(queue['prefix_adoption']);need(terminal['prefix_group']==adoption['validation'],'EXACT_ADOPTED_PREFIX_SOURCE')


def coverage_contract(offsets,keys,cases,gold_count):
 need(sorted(offsets)==list(range(0,252,8)) and len(offsets)==len(set(offsets)) and keys==293202,'FULL32_DISJOINT_OFFSET_AND_KEYS')
 need(cases==gold_count,'FULL_ACTUAL_GOLD_CASES')

def preflight_terminal(binding):
 for ref in binding['pins']:checked(ref)
 started=doc(binding['started']);release=doc(binding['remaining_release']);queue=doc(binding['queue']);terminal=doc(pin(Q/'SELECTION_TERMINAL_8.json'))
 need(not list(Q.glob('FAILED_*.json')),'OWNER_FAILURE_PRESERVED_NO_HANDOFF')
 done=[doc(pin(Path(j['directory'])/'COMPLETED.json'))for j in queue['jobs']]
 terminal_contract(binding,started,release,queue,terminal,done)
 groups=[terminal['prefix_group']]+terminal['completed'];files=[];offsets=[];keys=0;cases=0
 from receipts import collect_receipt
 for group in groups:
  proof=doc(group['proof']);collect_receipt(group,proof,doc(group['check_exit']),doc(group['check_launch']));need(proof['request']==queue['request'] and proof['gold']==queue['gold'],'ALL_ONE_ANNUAL_SCOPE');offsets+=proof['offsets'];keys+=proof['keys'];cases+=doc(proof['partial_check'])['independent_samples'];files+=proof['pairs']
 gold=doc(queue['gold']);need(len(gold['values'])==gold['sample_count'],'ORIGINAL_UNCHANGED_GOLD_COUNT');coverage_contract(offsets,keys,cases,gold['sample_count'])
 full_scope_output_budget(doc(queue['request']),files)
 for ref in files:checked(ref) # immutable source hashes only, never recalculate passed factors/partial comparisons
 return dict(terminal=pin(Q/'SELECTION_TERMINAL_8.json'),groups=groups,keys=keys,samples=cases,compressed_bytes=sum(r['bytes']for r in files),owner_gone_observed=True,owner_native_exit_not_fabricated=True,formal_credit=0)


def main():
 binding=doc(pin(H/'BINDING.json'))
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)
 with(H/'handoff.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  save(H/'WAITING.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),owner=binding['owner'],remaining_release=binding['remaining_release'],formal_credit=0))
  while owner_identity(binding['owner'],process_identity(binding['owner']['pid'])):time.sleep(15)
  evidence=preflight_terminal(binding);save(H/'OWNER_TERMINAL_SOURCE_VALIDATION.json',evidence)
  fullcollect=load(FROOT/'fullcollect.py','_frozen_current0_fullcollect_plan');bundle=H/'collect_plan';fullcollect.prepare_current0(bundle)
  dispatch=pin(bundle/'COLLECT_DISPATCH_PLAN.json');releasepath=FROOT/'ROOT_COLLECT_RELEASE_FROM_HANDOFF.json';refpath=FROOT/'ROOT_COLLECT_RELEASE_REF.json'
  need(not releasepath.exists() and not refpath.exists() and not(FROOT/'collect.lock').exists(),'NO_PRIOR_COLLECT_DISPATCH_OR_NATIVE_RETRY')
  runtime_release=dict(candidate_release=pin(FROOT/'RELEASE.json'),dispatch=dispatch,supervisor=binding['supervisor'],programmatic_dispatch=True,authority='ROOT_EXPLICIT_ONE_SHOT_HANDOFF_INSTRUCTION',human_approval_claimed=False,final_scope_adoption_claimed=False,post_authorized=False,source_owner_terminal=pin(H/'OWNER_TERMINAL_SOURCE_VALIDATION.json'))
  release_ref=save(releasepath,runtime_release);save(refpath,release_ref)
  argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(FROOT/'run_collect.py')]
  env=os.environ.copy()
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:env[key]='2'
  with(H/'collect_controller.log').open('x')as log:
   child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,env=env,start_new_session=True);identity=process_identity(child.pid);need(identity is not None,'ACTUAL_COLLECT_CONTROLLER_IDENTITY')
   save(H/'collect_controller.launch.json',dict(pid=child.pid,identity=identity,argv=argv,original_child_phase_cap=1<<30,threads=2,formal_credit=0));code=child.wait()
  save(H/'collect_controller.exit.json',dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',formal_credit=0));need(code==0,'COLLECT_CONTROLLER_FAILED_NO_RETRY')
  native=FROOT/'native/cross26.2011.bucket00.composite.fullcheck';e=doc(pin(native/'check.exit.json'));l=doc(pin(native/'check.launch.json'));dispatchdoc=doc(dispatch)
  need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'] and l['argv']==dispatchdoc['argv'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'ACTUAL_ORIGINAL_FULLCOLLECT_CHECK0')
  collection=pin(bundle/'full_collection/COMPOSITE_COLLECTION.json');r=doc(collection);check=doc(r['full_check'])
  need(r['metadata_merge_pid']==e['pid'] and check['complete'] is True and check['full_keys']==293202 and check['independent_samples']==evidence['samples'] and check['differences']==0,'REAL_FULL_SCOPE_COMPOSITE_CHECK')
  save(H/'TERMINAL.json',dict(status='CURRENT0_FULL_COMPOSITE_NATIVE0_WAIT_ROOT_ADOPTION_NO_POST',collection=collection,full_check=r['full_check'],collect_plan=dispatchdoc['collect_plan'],collect_launch=pin(native/'check.launch.json'),collect_exit=pin(native/'check.exit.json'),controller_exit=pin(H/'collect_controller.exit.json'),root_adoption_written=False,formal_posted=False,goal_complete=False))
if __name__=='__main__':
 try:main()
 except BaseException as e:
  path=H/'collect_controller.launch.json';launched=doc(pin(path))if path.exists()else None;live=process_identity(launched['pid'])if launched else None
  save(H/f'FAILED_{time.time_ns()}.json',dict(error=repr(e),retry=False,owner_left_untouched=True,collect_controller_launch=pin(path)if path.exists()else None,observed_controller_identity=live,controller_stop_not_claimed=live is not None,formal_posted=False));raise

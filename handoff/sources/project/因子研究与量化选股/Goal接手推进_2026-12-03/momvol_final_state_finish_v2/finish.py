"""One-shot deterministic ROOT-delegated evidence adoption and original final driver."""
from pathlib import Path
from datetime import datetime,timezone
import sys,os,json,hashlib,importlib.util,time,subprocess,fcntl,signal,resource
H=Path(__file__).resolve().parent;G=H.parent;C=G/'momvol_final_state_context_candidate_v2';OWN=G/'momvol_own_bound_full_v1';TASK='momvol.final.state.full489677';PY=G.parent.parent/'.venv-qlib/bin/python'
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity,group_rss

def need(v,label):
 if not v:raise ValueError(label)
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256();size=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);size+=len(b)
 return dict(path=str(p),bytes=size,sha256=h.hexdigest())
def checked(r):need(pin(r['path'])==r,'PIN_DRIFT');return Path(r['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2)
 return pin(p)
def load(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 for r in doc(C/'RELEASE.json')['pins']:checked(r)
def collect_receipt(launch,exit,plan):
 need(launch['pid']==exit['pid']==plan['child_pid']and launch['identity']==exit['identity']==plan['child_identity'],'EXACT_COLLECT_CHILD_PID_START')
 need(launch['argv']==[str(PY),'-B','-u',str(C/'recover.py'),'collect',TASK]and launch['rss_cap']==1<<30,'EXACT_ORIGINAL_COLLECT_ARGV_BUDGET')
 need(exit['source']=='OWN_SUBPROCESS_WAIT'and type(exit['native_exit'])is int and exit['native_exit']==0 and exit['reason']is None and exit['peak_sampled_rss']<=1<<30,'ACTUAL_COLLECT_NATIVE0_1GIB')
 return True

def wait_gap(child_identity,parent_identity,plan,elapsed):
 need(parent_identity is not None and list(parent_identity)==plan['parent_identity'],'COLLECT_PARENT_GONE_OR_IDENTITY_CHANGED_WITHOUT_EXIT')
 if child_identity is not None:need(list(child_identity)==plan['child_identity'],'COLLECT_CHILD_PID_REUSED')
 else:need(elapsed<=60,'COLLECT_RECEIPT_WRITE_GRACE_EXCEEDED')
 return True

def wait_collect(plan):
 phase=C/'native'/TASK;started=time.monotonic();launch=doc(checked(plan['collect_launch']));need(launch['pid']==plan['child_pid']and launch['identity']==plan['child_identity'],'BOUND_COLLECT_LAUNCH')
 gone_at=None
 while not(phase/'collect.exit.json').exists():
  release();child_identity=process_identity(plan['child_pid']);parent_identity=process_identity(plan['parent_pid'])
  # The source child may have exited while its real parent has not yet polled
  # wait()/written receipt. Recheck receipt before judging parent or PID state.
  if(phase/'collect.exit.json').exists():break
  if child_identity is None and gone_at is None:gone_at=time.monotonic()
  wait_gap(child_identity,parent_identity,plan,0 if gone_at is None else time.monotonic()-gone_at)
  need(time.monotonic()-started<7300,'BOUNDED_COLLECT_WAIT');time.sleep(.5 if child_identity is None else 5)
 exit=doc(phase/'collect.exit.json');collect_receipt(launch,exit,plan)
 # Existing source parent must finish before any context import/collector reuse.
 for _ in range(120):
  actual=process_identity(plan['parent_pid'])
  if actual is None:break
  need(list(actual)==plan['parent_identity'],'COLLECT_PARENT_PID_REUSED');time.sleep(.5)
 else:raise ValueError('COLLECT_PARENT_NOT_EXITED')
 return dict(launch=plan['collect_launch'],exit=pin(phase/'collect.exit.json'),parent_dispatch=plan['parent_dispatch'])

def validate_collection():
 release();life=load(C/'lifecycle.py','_finish_original_lifecycle');binding=doc(C/'SOURCE_OWNER_BINDING.json');actual=life.complete_terminal(OWN,binding);collection=doc(C/'COLLECTION.json');life.bind_collection(actual,collection)
 need(collection['complete']and collection['keys']==489677 and len(collection['records'])==525 and len(collection['reused12']['keys'])==12 and not collection['waiting']and not collection['errors'],'FULL525_PLUS_REUSE12')
 need(collection['source_queue_release']==pin(OWN/'RELEASE.json')and collection['source_plan']==pin(OWN/'PLAN.json')and collection['source_queue_terminal']==actual['terminal']and collection['source_queue_started']==actual['started']and collection['source_queue_dispatch']==actual['dispatch']and collection['source_queue_identity']==actual['identity'],'EXACT_ACTUAL_OWNER_COLLECTION_BINDING')
 # Import original helpers only AFTER the existing collect has exited. C.collect
 # is deliberately NOT called here. Final phases independently call it themselves.
 sys.path.insert(0,str(C));context=load(C/'context.py','_finish_original_context');_,E,_=context.helpers();plan=E.doc(OWN/'PLAN.json');native_count=artifact_count=0
 for scope in plan['buckets']:E.native(OWN,E.task(scope['bucket']),'prepare');native_count+=1
 for record in collection['records']:
  for ref in record['artifacts']:E.checked(ref);artifact_count+=1
  for phase,expected in record['native'].items():
   observed=E.native(OWN,E.task(record['bucket'],record['batch']),phase);need(observed==expected,'EXACT_ORIGINAL_BATCH_NATIVE_METADATA');native_count+=1
 reuse=E.reuse12();need(reuse==collection['reused12'],'EXACT_ORIGINAL_REUSE12_PROOF')
 need(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<1<<30,'FINISH_VALIDATOR_1GIB')
 return collection,dict(actual_owner=actual,collection=pin(C/'COLLECTION.json'),records=525,reused12=12,keys=489677,counts=collection['counts'],artifact_pins_checked=artifact_count,native_phase_proofs_checked=native_count,source_own_gate_calls=0,C_collect_calls=0,formal_credit=0)

def run_final():
 need(not any((C/p).exists()for p in['final.lock','EXPECTED_READY.json','PRODUCED.json','CHECK.json','TERMINAL.json']),'PRIOR_FINAL_ATTEMPT_PRESERVED_NO_RETRY')
 for phase in['expected','produce','check']:need(not(C/'native'/TASK/(phase+'.launch.json')).exists(),'NO_FINAL_PHASE_RETRY')
 argv=[str(PY),'-B','-u',str(C/'run.py'),'run'];env=os.environ.copy()
 for n in['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:env[n]='2'
 with(H/'final.log').open('x')as log:
  child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,start_new_session=True,env=env);identity=process_identity(child.pid);need(identity is not None,'FINAL_DRIVER_START_IDENTITY');save(H/'FINAL.launch.json',dict(pid=child.pid,identity=identity,argv=argv,original_each_phase_rss_cap=1<<30,effects=False));started=time.monotonic();peak=0;reason=None
  try:
   while child.poll()is None:
    peak=max(peak,group_rss().get(child.pid,0));need(time.monotonic()-started<3*7210+120,'ORIGINAL_THREE_PHASE_DURATION_BOUND');time.sleep(1)
   code=child.wait()
  except BaseException as error:
   # Original per-phase supervisors remain responsible for their1GiB/7200s
   # limits. Never describe a still-live original driver/phase as stopped.
   phases=[]
   for name in ['expected','produce','check']:
    path=C/'native'/TASK/(name+'.launch.json')
    if path.exists():
     launch=doc(path);phases.append(dict(phase=name,launch=pin(path),recorded_identity=launch['identity'],observed_identity=process_identity(launch['pid']),exit_present=(path.parent/(name+'.exit.json')).exists()))
   save(H/'FINAL_UNSETTLED.json',dict(status='COORDINATOR_EXCEPTION_OR_TIMEOUT_DRIVER_NOT_ASSUMED_STOPPED',reason=repr(error),driver_pid=child.pid,driver_identity=identity,observed_driver_identity=process_identity(child.pid),driver_poll=child.poll(),phase_observations=phases,original_phase_resource_supervisors_unchanged=True,formal_credit=0))
   raise
 save(H/'FINAL.exit.json',dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',reason=reason,seconds=time.monotonic()-started,peak_driver_group_rss=peak,original_phase_rss_cap=1<<30,effects=False));need(code==0,'FINAL_NATIVE_FAILURE_PRESERVED_NO_RETRY')
 sys.path.insert(0,str(C));context=load(C/'context.py','_finish_final_proof_context');_,E,_=context.helpers();native={p:E.native(C,TASK,p)for p in['expected','produce','check']};terminal=doc(C/'TERMINAL.json');need(terminal['status']=='FULL489677_MOMVOL_CANONICAL_STATE_NATIVE0_WAIT_ROOT_NO_POST'and terminal['formal_credit']==0,'EXACT_FINAL_TERMINAL')
 check=doc(C/'CHECK.json');need(check['status']=='FULL_MOMVOL_CANONICAL_KEYS_STATES_METADATA_CLOCKS_INDEPENDENT_EXPECTED_MATCH'and check['keys']==489677 and sum(check['counts'].values())==489677 and check['finite_arithmetic_cases']==check['formal_credit']==0 and check['efficacy_authorized']is False,'EXACT_FINAL_CHECK_NOT_FINITE_FACTOR')
 for key in['output','expected','collection']:E.checked(check[key])
 expected=doc(C/'EXPECTED_READY.json');produced=doc(C/'PRODUCED.json');need(produced['expected_ready']==pin(C/'EXPECTED_READY.json')and expected['collection']==pin(C/'COLLECTION.json')and expected['root_collection_adoption']==pin(C/'ROOT_OWN_COLLECTION_ADOPTION.json')and expected['release']==pin(C/'RELEASE.json'),'FINAL_CHAIN')
 save(H/'TERMINAL.json',dict(status='ORIGINAL_MOMVOL_FINAL_STATE_PHASES_NATIVE0_AND_EVIDENCE_CLOSED_NOT_FORMAL_POST',native=native,driver_exit=pin(H/'FINAL.exit.json'),original_terminal=pin(C/'TERMINAL.json'),check=pin(C/'CHECK.json'),counts=check['counts'],keys=489677,formal_credit=0,efficacy_authorized=False,effects=False))

def main():
 need(sys.argv[1:]==['run'],'ONE_EXPLICIT_RUN');release()
 with(H/'finish.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);plan=doc(H/'WAIT_PLAN.json');save(H/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),plan=pin(H/'WAIT_PLAN.json'),release=pin(H/'RELEASE.json'),effects=False));collect_proof=wait_collect(plan);save(H/'COLLECT_NATIVE_PROOF.json',collect_proof);collection,proof=validate_collection();save(H/'OWN_COLLECTION_VALIDATION.json',proof)
  need(not(C/'ROOT_OWN_COLLECTION_ADOPTION.json').exists(),'EXISTING_ADOPTION_REQUIRES_REVIEW_NO_OVERWRITE');save(C/'ROOT_OWN_COLLECTION_ADOPTION.json',dict(status='ROOT_ADOPTED_COMPLETE_MOMVOL_OWN_BOUND_COLLECTION_NOT_FACTOR_PASS',collection=pin(C/'COLLECTION.json'),programmatic_evidence_adoption=True,human_approval_claimed=False,authority='ROOT_DELEGATED_THIS_ONE_SHOT_EVIDENCE_ADOPTION',validation=pin(H/'OWN_COLLECTION_VALIDATION.json'),native_collect=collect_proof,source_own_recomputed=False,formal_credit=0,effects=False));run_final()
if __name__=='__main__':
 try:main()
 except BaseException as error:
  save(H/('FAILED_'+str(time.time_ns())+'.json'),dict(status='COORDINATOR_FAILURE_PRESERVED_NO_RETRY_DRIVER_STATE_NOT_ASSUMED',reason=repr(error),pid=os.getpid(),formal_credit=0,effects=False));raise

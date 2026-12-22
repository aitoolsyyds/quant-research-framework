"""Three exact one-shot owner -> scope-exclusive fullcheck handoffs. No post/adoption/globalref."""
from pathlib import Path
import json,sys,os,time,fcntl,importlib.util
H=Path(__file__).absolute().parent;G=H.parent;CROOT=G/'cross26_2011_segmented_controller_candidate_v1';V=G/'cross26_block_continuation_candidate_v6'
sys.path.insert(0,str(V));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'))
from adapter import pin,checked
from pair_validation import doc,need
from execution import full_scope_output_budget
from processes import process_identity

def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
C=load(CROOT/'controller.py','_frozen63_handoff_services');old=load(G/'cross26_2011_bucket00_fullcollect_handoff_candidate_v1/run.py','_existing_owner_identity_handoff');owner_identity=old.owner_identity
full_collect_plan=C.full_collect_plan
supervisor_factory=C.supervisor_factory

def save(p,r):
 p.parent.mkdir(parents=True,exist_ok=True)
 with p.open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
 return pin(p)

def selection_contract(binding,selection,queue):
 need(binding['scope']in {'cross26.01.2011','cross26.02.2011','cross26.03.2011'} and binding['scope']==selection['scope']==queue['scope'],'EXACT_THREE_SCOPE_SELECTION')
 need(selection['candidate_release']==pin(CROOT/'RELEASE.json') and selection['scope_queue']==binding['scope_queue'],'EXACT_FROZEN_CONTROLLER_QUEUE')
 need(selection['allowed_segments']==[j['id']for j in queue['jobs']] and len(queue['jobs'])==16 and queue['validated_prefix_groups']==[] and queue['original_failed_prefix_reused'] is False,'ALL16_FRESH_SEGMENTS_NO_PREFIX')
 need(binding['owner']['kind']in {'DIRECT_CONTROLLER_NO_PARENT_TERMINAL','PARALLEL_ATTEMPT_TERMINAL'},'EXACT_OWNER_EVIDENCE_KIND')


def attempt_contract(binding,started,terminal,groups):
 need(started['candidate_release']==binding['owner_program_release'] and started['runtime_argv']==binding['owner_runtime_argv'],'EXACT_ATTEMPT_PROGRAM_RUNTIME')
 need(started['pid']==binding['owner']['pid'] and started['identity']==binding['owner']['identity'] and started['scope']==binding['scope'] and started['selection']==binding['selection'] and started['scope_queue']==binding['scope_queue'],'EXACT_ATTEMPT_START_SOURCE')
 need(terminal['scope']==binding['scope'] and terminal['validated_groups']==groups and terminal['whole_scope_collected'] is False and terminal['monolithic_compute_success_claimed'] is False and terminal['formal_credit']==0,'ACTUAL_ATTEMPT_TERMINAL_ALL_GROUPS')


def complete_sources(binding):
 for ref in binding['pins']:checked(ref)
 selection=doc(binding['selection']);queue=doc(binding['scope_queue']);selection_contract(binding,selection,queue);groups=[];proofs=[];seen=[]
 for job in queue['jobs']:
  done=doc(pin(Path(job['directory'])/'COMPLETED.json'));need(done['status']=='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE','ALL16_COMPLETED_REQUIRED');item=done['validated_group'];proof=C.validated_job(queue,job,item)
  native=CROOT/'native'/(queue['scope']+'.segment.'+job['id']);need(proof['kind']=='NEW_NATIVE_SEGMENT' and Path(proof['launch']['path'])==native/'compute.launch.json' and Path(proof['exit']['path'])==native/'compute.exit.json','EXACT_SCOPE_JOB_ORIGINAL_NATIVE_OWNER')
  need(Path(item['validation_plan']['path'])==Path(job['directory'])/'VALIDATION_PLAN.json' and doc(proof['segment_execution_binding'])['segment_plan']==job['plan'] and all(Path(ref['path']).parent==Path(job['directory'])/'output'for ref in proof['pairs']),'EXACT_SEGMENT_PLAN_AND_PAIR_DIRECTORY')
  groups.append(item);proofs.append(proof);seen+=proof['offsets']
 need(sorted(seen)==queue['full_offsets'] and len(seen)==len(set(seen)) and sum(p['keys']for p in proofs)==queue['keys'] and sum(doc(p['partial_check'])['independent_samples']for p in proofs)==queue['sample_count'],'FULL_SCOPE_DISJOINT_KEYS_ACTUAL_GOLD')
 files=[r for p in proofs for r in p['pairs']];full_scope_output_budget(doc(queue['request']),files)
 for ref in files:checked(ref)
 if binding['owner']['kind']=='PARALLEL_ATTEMPT_TERMINAL':
  attempt=Path(binding['attempt_directory']);need(not(attempt/'FAILED.json').exists(),'ATTEMPT_FAILURE_PRESERVED');started=doc(binding['started']);attempt_contract(binding,started,doc(pin(attempt/'TERMINAL.json')),groups)
 else:
  dispatch=doc(binding['dispatch']);need(dispatch['pid']==binding['owner']['pid'] and dispatch['selection']==binding['selection'] and dispatch['argv']==binding['owner_launch_argv'],'EXACT_DIRECT_CONTROLLER_DISPATCH_NO_PARENT_WAIT_CLAIM')
 return queue,groups


def main():
 need(len(sys.argv)==2,'EXACT_FROZEN_HANDOFF_SELECTION_REF_CLI')
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)
 wrapper=Path(sys.argv[1]);need(wrapper.is_absolute() and wrapper.resolve()==wrapper and not wrapper.is_symlink(),'EXACT_HANDOFF_REF_PATH')
 table=doc(pin(H/'SELECTIONS.json'));matches=[r for r in table['entries']if r['wrapper']==pin(wrapper)];need(len(matches)==1,'ROOT_PREPARED_UNIQUE_HANDOFF_SELECTION')
 binding_ref=json.loads(wrapper.read_text());need(binding_ref==matches[0]['binding'],'EXACT_BINDING_REF');binding=doc(binding_ref);selection_contract(binding,doc(binding['selection']),doc(binding['scope_queue']))
 own=H/'scopes'/binding['scope']
 with(own/'handoff.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);save(own/'WAITING.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),owner=binding['owner'],binding=binding_ref,parent_native_wait_not_claimed=True))
  while owner_identity(binding['owner'],process_identity(binding['owner']['pid'])):time.sleep(15)
  queue,groups=complete_sources(binding);save(own/'SOURCE_COMPLETION.json',dict(scope=binding['scope'],validated_groups=groups,owner_gone_observed=True,parent_native_zero_not_fabricated=True,keys=queue['keys'],samples=queue['sample_count'],formal_credit=0))
  dispatchref=full_collect_plan(binding['scope_queue'],own/'collect_plan');dispatch=doc(dispatchref);task=queue['scope']+'.composite.fullcheck';native=CROOT/'native'/task
  need(not native.exists(),'NO_PRIOR_FULLCHECK_NATIVE_NO_RETRY')
  sup=supervisor_factory(checked(binding['supervisor']));sup.EXACT_ARGV=dispatch['argv']
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  sup.phase(task,'check')
  e=doc(pin(native/'check.exit.json'));l=doc(pin(native/'check.launch.json'));target=Path(dispatch['argv'][-1]);collection=pin(target/'COMPOSITE_COLLECTION.json');r=doc(collection);full=doc(r['full_check'])
  need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid']==r['metadata_merge_pid'] and e['identity']==l['identity'] and l['argv']==dispatch['argv'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'REAL_SCOPE_FULLCHECK_NATIVE0')
  need(full['complete'] is True and full['full_keys']==queue['keys'] and full['independent_samples']==queue['sample_count'] and full['differences']==0,'FULL_ACTUAL_SCOPE_AND_GOLD')
  save(own/'TERMINAL.json',dict(status='SCOPE_ORIGINAL_FULLCHECK_NATIVE0_WAIT_ROOT_NO_POST',scope=queue['scope'],collect_dispatch=dispatchref,collect_plan=dispatch['collect_plan'],collection=collection,full_check=r['full_check'],collect_launch=pin(native/'check.launch.json'),collect_exit=pin(native/'check.exit.json'),root_final_adoption_written=False,formal_posted=False,goal_complete=False))
if __name__=='__main__':
 try:main()
 except BaseException as e:
  save(H/f'FAILED_{os.getpid()}_{time.time_ns()}.json',dict(error=repr(e),retry=False,existing_owners_left_untouched=True,formal_posted=False));raise

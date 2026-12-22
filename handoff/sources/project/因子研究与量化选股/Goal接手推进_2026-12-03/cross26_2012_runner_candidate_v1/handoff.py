"""After exact full-selection owner ends, reuse original fullcollector and phase; no post."""
from pathlib import Path
import json,sys,time,os,fcntl
import runner as R
H=R.H;G=R.G
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity


def full_selection(binding,started,selection,q,terminal,groups):
 R.need(binding['candidate_release']==R.pin(H/'RELEASE.json') and started['candidate_release']==binding['candidate_release'] and started['scope']==binding['scope']==q['scope']==R.A.SCOPE and started['scope_queue']==binding['scope_queue']==selection['scope_queue'],'EXACT2012_FULLCHECK_OWNER_AND_QUEUE')
 R.need(started['pid']==binding['owner']['pid'] and started['identity']==binding['owner']['identity'] and started['selection']==binding['selection'],'EXACT_BOUND_FULL_SELECTION_OWNER_IDENTITY')
 R.need(selection['allowed_segments']==[j['id']for j in q['jobs']] and terminal['scope']==R.A.SCOPE and terminal['validated_groups']==groups and terminal['whole_scope_collected'] is False and terminal['monolithic_compute_success_claimed'] is False,'ACTUAL_FULL16_OWNER_TERMINAL_NO_MONOLITHIC_ZERO')


def main():
 R.need(len(sys.argv)==2,'EXACT_ROOT_OWNER_BINDING_REF_CLI');R.verify_release();wrapper=Path(sys.argv[1]);ref=json.loads(wrapper.read_text());b=R.doc(ref)
 R.need(b['candidate_release']==R.pin(H/'RELEASE.json'),'ROOT_SELECTED_HANDOFF_VERSION')
 started=R.doc(b['started']);selection=R.doc(b['selection']);q=R.selection_contract(selection,R.doc(b['scope_queue']));attempt=Path(b['started']['path']).parent
 with(H/'fullcheck_handoff.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  R.save(H/'WAITING_FULLCHECK.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),binding=ref,parent_native_zero_not_claimed=True))
  while True:
   actual=process_identity(b['owner']['pid'])
   if actual is None:break
   R.need(list(actual)==b['owner']['identity'],'OWNER_PID_REUSED');time.sleep(15)
  R.need(not(attempt/'FAILED.json').exists(),'OWNER_FAILURE_PRESERVED')
  groups=[];offsets=[];keys=0;cases=0;files=[]
  for job in q['jobs']:
   item=R.doc(R.pin(Path(job['directory'])/'COMPLETED.json'))['validated_group'];proof=R.validated_job(q,job,item);groups.append(item);offsets+=proof['offsets'];keys+=proof['keys'];cases+=R.doc(proof['partial_check'])['independent_samples'];files+=proof['pairs']
   native=H/'native'/(q['scope']+'.segment.'+job['id']);R.need(Path(proof['launch']['path'])==native/'compute.launch.json'and Path(proof['exit']['path'])==native/'compute.exit.json'and R.doc(proof['segment_execution_binding'])['segment_plan']==job['plan'],'ORIGINAL2012_JOB_NATIVE_PLAN_SOURCE')
  full_selection(b,started,selection,q,R.doc(R.pin(attempt/'TERMINAL.json')),groups)
  R.need(sorted(offsets)==q['full_offsets'] and len(offsets)==len(set(offsets)) and keys==q['keys'] and cases==q['sample_count'],'FULL_SCOPE_UNION_AND_ACTUAL_GOLD')
  from execution import full_scope_output_budget
  full_scope_output_budget(R.doc(q['request']),files)
  for r in files:R.checked(r)
  dispatchref=R.full_collect_plan(b['scope_queue'],H/'fullcheck_plan');dispatch=R.doc(dispatchref);task=q['scope']+'.composite.fullcheck';R.need(not(H/'native'/task).exists(),'NO_FULLCHECK_RETRY')
  sup=R.supervisor_factory(G/'fiscal_partial_recovery/supervise.py');sup.EXACT_ARGV=dispatch['argv']
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  sup.phase(task,'check')
  native=H/'native'/task;e=R.doc(R.pin(native/'check.exit.json'));l=R.doc(R.pin(native/'check.launch.json'));collection=R.pin(Path(dispatch['argv'][-1])/'COMPOSITE_COLLECTION.json');result=R.doc(collection);check=R.doc(result['full_check'])
  R.need(e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and e['pid']==l['pid']==result['metadata_merge_pid']and e['identity']==l['identity']and l['argv']==dispatch['argv']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30 and check['full_keys']==keys and check['independent_samples']==cases and check['complete']is True and check['differences']==0,'ACTUAL2012_FULLCHECK_NATIVE_ZERO')
  R.save(H/'FULLCHECK_TERMINAL.json',dict(status='ORIGINAL2012_FULLCHECK_NATIVE0_WAIT_ROOT_NO_POST',collection=collection,collect_plan=dispatch['collect_plan'],collect_launch=R.pin(native/'check.launch.json'),collect_exit=R.pin(native/'check.exit.json'),root_final_adoption_written=False,formal_posted=False,formal_credit=0))
if __name__=='__main__':main()

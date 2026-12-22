"""Exact first-scope completion to original63-scope controller, one existing slot."""
from pathlib import Path
import json,sys,time,os,subprocess,importlib.util,fcntl
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'cross26_2011_remaining_queue_v1';FIRST=G/'cross26_2011_production_execution_v1';TASK='cross26.2011.bucket00.production'
sp=importlib.util.spec_from_file_location('_root_cross2011_original_queue',Q/'controller.py');q=importlib.util.module_from_spec(sp);sp.loader.exec_module(q)
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
def main():
 b=q.doc(H/'BINDING.json')
 for ref in b['pins']:q.checked(ref)
 with(H/'handoff.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);q.save(H/'WAITING.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),owner=b['owner'],formal_credit=0))
  while True:
   current=process_identity(b['owner']['pid'])
   if current is None:break
   q.need(list(current)==b['owner']['identity'],'FIRST_OWNER_PID_REUSED');time.sleep(15)
  for ref in b['pins']:q.checked(ref)
  q.need(q.doc(FIRST/'TERMINAL.json')['status']=='PRODUCTION_ORIGINAL_STREAMCHECK_NATIVE0_WAIT_ROOT_ADOPTION_NOT_POSTED','FIRST_NOT_COMPLETE')
  d=FIRST/'native'/TASK
  for kind in ['compute','check']:
   q.native(d,kind,['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(FIRST/'recover.py'),kind,TASK])
  closure=q.result_closure(q.FIRST,293202,q.doc(d/'compute.exit.json')['pid'])
  q.need(not(Q/'ROOT_BUCKET00_ADOPTION.json').exists(),'PRIOR_ADOPTION_REQUIRES_ROOT_REVIEW')
  q.preflight()
  a=dict(status='ROOT_ACCEPTED_CROSS26_2011_BUCKET00_FULL_PRODUCTION_AND_CHECK',scope=dict(year='2011',bucket=0),formal_post_required=False,formal_credit=0,programmatic_evidence_adoption=True,human_approval_claimed=False,authority='ROOT_ONE_SHOT_ORIGINAL_FULL_CLOSURE_ADOPTION',closure=closure)
  for name,path in [('result_ready',q.FIRST/'production_output/RESULT_READY.json'),('check_receipt',q.FIRST/'CHECK_RECEIPT.json'),('compute_exit',d/'compute.exit.json'),('check_exit',d/'check.exit.json'),('controller_terminal',FIRST/'TERMINAL.json')]:a[name]=q.pin(path)
  q.save(Q/'ROOT_BUCKET00_ADOPTION.json',a);adopted=q.gate();q.save(H/'SLOT_RELEASE_ACCEPTANCE.json',dict(adoption=adopted,keys=293202,samples=312,formal_credit=0))
  argv=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(Q/'controller.py'),'run']
  env=os.environ.copy()
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:env[k]='2'
  with(H/'queue.log').open('x')as log:
   child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,env=env,start_new_session=True);identity=process_identity(child.pid);q.need(identity is not None,'QUEUE_START_IDENTITY')
   q.save(H/'queue.launch.json',dict(pid=child.pid,identity=identity,argv=argv,original_per_phase_limits_retained=True,formal_credit=0));code=child.wait()
  q.save(H/'queue.exit.json',dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',formal_credit=0));q.need(code==0,'QUEUE_FAILED_NO_RETRY')
  q.save(H/'TERMINAL.json',dict(status='ORIGINAL63_SCOPE_QUEUE_EXIT0_WAIT_ROOT_COLLECTION',formal_credit=0))
if __name__=='__main__':
 try:main()
 except BaseException as e:q.save(H/f'FAILED_{time.time_ns()}.json',dict(error=repr(e),formal_credit=0));raise

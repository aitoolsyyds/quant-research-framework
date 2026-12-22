"""Single slot handoff: exact NS2 owner completion, original proof, original NS1 lane."""
from pathlib import Path
import importlib.util,json,sys,os,time,subprocess,hashlib,fcntl
H=Path(__file__).resolve().parent;G=H.parent
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,d):
 with Path(p).open('x')as f:json.dump(d,f,ensure_ascii=False,indent=2)
def main():
 b=doc(H/'BINDING.json')
 for r in b['pins']:assert pin(r['path'])==r,'PIN_DRIFT'
 spec=importlib.util.spec_from_file_location('_slot_original_ns2',G/'technical_ns2_remaining_queue_v1/run.py');q=importlib.util.module_from_spec(spec);sys.modules[spec.name]=q;spec.loader.exec_module(q)
 with(H/'handoff.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  save(H/'WAITING.json',dict(pid=os.getpid(),identity=q.process_identity(os.getpid()),owner=b['owner'],formal_credit=0))
  while True:
   current=q.process_identity(b['owner']['pid'])
   if current is None:break
   assert list(current)==b['owner']['identity'],'OWNER_PID_REUSED'
   time.sleep(15)
  terminal=doc(q.HERE/'TERMINAL.json')
  assert terminal['status']=='THREE_NS2_SCOPES_NATIVE_AND_COLLECTED_VERIFIED_NOT_POSTED'
  records=[q.completed(job,q.HERE/'jobs'/f'{job[0]}_{job[1]}_{job[2]}')for job in q.JOBS]
  assert terminal['records']==records and terminal['keys']==195288 and terminal['samples']==24
  for r in b['pins']:assert pin(r['path'])==r,'HANDOFF_PIN_DRIFT'
  target=G/'technical_27_30_single_lane_v1'
  assert not(target/'attempts').exists(),'TARGET_PREEXISTING_ATTEMPT_NO_DUPLICATE'
  save(H/'SLOT_RELEASE_ACCEPTANCE.json',dict(status='EXACT_PREDECESSOR_COMPLETE_ORIGINAL_COLLECTORS_RECHECKED',terminal=pin(q.HERE/'TERMINAL.json'),keys=195288,samples=24,formal_credit=0))
  env=os.environ.copy()
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:env[k]='2'
  argv=[str(q.PYTHON),'-B','-u',str(target/'run.py'),'run']
  with(H/'production.log').open('x')as log:
   child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,env=env,start_new_session=True);identity=q.process_identity(child.pid)
   assert identity is not None
   save(H/'production.launch.json',dict(pid=child.pid,identity=identity,argv=argv,original_per_phase_resource_limits_retained=True,formal_credit=0))
   code=child.wait()
  save(H/'production.exit.json',dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',formal_credit=0))
  assert code==0,'ORIGINAL_LANE_FAILED_NO_RETRY'
  save(H/'TERMINAL.json',dict(status='ORIGINAL_32_SCOPE_LANE_NATIVE0_WAIT_ROOT_COLLECTION',formal_credit=0))
if __name__=='__main__':
 try:main()
 except BaseException as e:
  save(H/f'FAILED_{time.time_ns()}.json',dict(error=repr(e),formal_credit=0));raise

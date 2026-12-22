"""One-shot bound producer exit -> frozen original QA -> WAIT_ROOT. No factor/post."""
from pathlib import Path
import json,hashlib,sys,time,os,subprocess,fcntl,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;E=G/'technical_27_2024_firstblock_execution_v3';Q=G/'technical_27_2024_firstblock_qa_v3_binding_v1';TASK='tech265.27.2024.109467.dailycompact.firstblock';QTASK='109467.2024.firstblock.qa.v3';PY=G.parent.parent/'.venv-qlib/bin/python'
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def need(ok,label):
 if not ok:raise ValueError(label)
def pin(path):
 path=Path(path).resolve();h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for block in iter(lambda:f.read(1<<20),b''):n+=len(block);h.update(block)
 return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT');return Path(ref['path'])
def doc(path):return json.loads(Path(path).read_bytes())
def save(path,obj):
 with Path(path).open('x')as f:json.dump(obj,f,indent=2)
 return pin(path)
def qa_module():
 spec=importlib.util.spec_from_file_location('_handoff_frozen_exact_qa',Q/'qa.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def state(binding,parent,child,files_complete,exit,elapsed):
 for label,current in [('driver',parent),('native',child)]:
  need(current is None or list(current)==binding[label]['identity'],'SOURCE_PID_REUSED_'+label)
 if exit is not None:need(exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None,'PRODUCER_FAILED_NO_QA')
 if parent is None and not files_complete:raise ValueError('DRIVER_GONE_WITHOUT_COMPLETE_TERMINAL_NO_QA')
 if child is None and not files_complete:need(elapsed<=60,'PRODUCER_RECEIPT_WRITE_GRACE_EXCEEDED')
 # Files cannot make a live PID terminal. Grace only covers dead child/live parent publishing receipt.
 return 'READY'if parent is None and child is None and files_complete else 'WAIT'

def receipt(launch,exit,expected,argv):
 need(launch['pid']==exit['pid']==expected['pid']and launch['identity']==exit['identity']==expected['identity'],'EXACT_NATIVE_PID_IDENTITY')
 need(launch['argv']==argv and launch['rss_cap']==1<<30,'EXACT_NATIVE_ARGV_CAP')
 need(exit['source']=='OWN_SUBPROCESS_WAIT'and type(exit['native_exit'])is int and exit['native_exit']==0 and exit['reason']is None and exit['peak_sampled_rss']<=1<<30,'ACTUAL_OWNWAIT0_1GIB')

def producer(binding):
 for ref in binding['pins']:checked(ref)
 need(doc(E/'ROOT_DISPATCH.json')['pid']==binding['driver']['pid']and doc(E/'run.RUN_TOPOLOGY.json')['supervisor_pid']==binding['driver']['pid'],'EXACT_BOUND_DRIVER_DISPATCH_TOPOLOGY')
 phase=E/'native'/TASK;launch=doc(phase/'compute.launch.json');exit=doc(phase/'compute.exit.json');receipt(launch,exit,binding['native'],[str(PY),'-B','-u',str(E/'recover.py'),'compute',TASK])
 qa=qa_module();qa.static();result,chain=qa.producer_chain() # frozen checks actual terminal/result/argv, no factor or QA execution
 need(result['pid']==binding['native']['pid']and result['result']['published']==1 and result['result']['complete']is False,'EXACT_FIRSTBLOCK_RESULT')
 cm=doc(checked(result['commit']));plan=doc(Q/'PLAN.json');folder=E/f"runs/109467/109467/block_{plan['offset']:03}"
 need(Path(result['commit']['path'])==folder/'COMMIT.json'and cm['native']==109467 and cm['dates']==plan['dates']and cm['keys']==1264,'EXACT_EXPECTED_FIRSTBLOCK_COMMIT')
 for kind,ref in cm['tables'].items():need(Path(ref['path'])==folder/(kind+'.parquet'),'EXACT_MEMBER_LOCATION');checked(ref)
 need(set(cm['tables'])=={'facts','clock','contract','envelope','path_refs','evidence_refs','shared'},'EXACT7_MEMBER_SET');checked(cm['window']);checked(result['stages']);checked(result['readback_admissions'])
 need(not(E/'runs/109467/READY.json').exists()and not(E/'runs/109467/109467/READY.json').exists(),'NO_YEAR_PASS')
 reuse=doc(E/'INPUT_REUSE_ACCEPTANCE.json')
 for ref in reuse['destination_members']:checked(ref)
 need(process_identity(binding['driver']['pid'])is None and process_identity(binding['native']['pid'])is None,'PRODUCER_STILL_LIVE_NO_QA')
 return dict(status='BOUND_PRODUCER_REAL_OWNWAIT0_COMPLETE_TERMINAL_AND_ARTIFACT_PINS_VERIFIED',chain=chain,commit=result['commit'],driver_gone_observed=True,driver_native_exit_not_fabricated=True,formal_credit=0)

def wait_producer(binding):
 phase=E/'native'/TASK;required=[phase/'compute.exit.json',E/'FIRSTBLOCK_RESULT.json',E/'TERMINAL.json'];gone_at=None
 while True:
  parent=process_identity(binding['driver']['pid']);child=process_identity(binding['native']['pid']);complete=all(p.is_file()for p in required);exit=doc(required[0])if required[0].is_file()else None
  # Re-read completeness after observing PID disappearance to cover ordinary publish polling races.
  if parent is None or child is None:complete=all(p.is_file()for p in required);exit=doc(required[0])if required[0].is_file()else None
  if child is None and gone_at is None:gone_at=time.monotonic()
  action=state(binding,parent,child,complete,exit,0 if gone_at is None else time.monotonic()-gone_at)
  if action=='READY':return producer(binding)
  time.sleep(15)

def qa_result(binding,controller_launch,controller_exit):
 need(controller_exit['source']=='OWN_SUBPROCESS_WAIT'and controller_exit['native_exit']==0 and controller_exit['pid']==controller_launch['pid']and controller_exit['identity']==controller_launch['identity'],'ACTUAL_QA_CONTROLLER_OWNWAIT0')
 phase=Q/'native'/QTASK;l=doc(phase/'check.launch.json');e=doc(phase/'check.exit.json');receipt(l,e,dict(pid=l['pid'],identity=l['identity']),[str(PY),'-B','-u',str(Q/'qa.py'),'check'])
 r=doc(Q/'QA_RESULT.json');need(r['status']=='FIRSTBLOCK_FULL_STRUCTURE_AND_ORIGINAL4_PRESPECIFIED_SAMPLES_PASS_NOT_YEAR'and r['native_pid']==l['pid'],'REAL_QA_RESULT_PID_STATUS')
 need(r['structure']['keys']==1264 and r['numeric']['checked']==r['numeric']['expected']==4 and r['numeric']['differences']==0 and r['numeric']['all_keys_independent_arithmetic']is False and r['year_complete']is False and r['formal_credit']==0,'EXACT_FULL_STRUCTURE_ORIGINAL4_NO_YEAR_ADOPTION')
 need(r['commit']==doc(E/'FIRSTBLOCK_RESULT.json')['commit'],'ONE_PRODUCER_COMMIT');checked(r['commit'])
 for ref in r['producer'].values():checked(ref)
 need(process_identity(l['pid'])is None,'QA_NATIVE_STILL_LIVE')
 return dict(result=pin(Q/'QA_RESULT.json'),launch=pin(phase/'check.launch.json'),exit=pin(phase/'check.exit.json'))

def main():
 need(sys.argv[1:]==['run'],'EXPLICIT_ROOT_HANDOFF_START')
 binding=doc(H/'BINDING.json')
 for ref in doc(H/'RELEASE.json')['pins']+binding['pins']:checked(ref)
 with(H/'handoff.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'WAITING.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),driver=binding['driver'],native=binding['native'],formal_credit=0))
  source=wait_producer(binding);save(H/'PRODUCER_COMPLETION_READBACK.json',source)
  need(not(Q/'native').exists()and not(Q/'QA_RESULT.json').exists(),'QA_ALREADY_STARTED_NO_DUPLICATE')
  for ref in binding['pins']:checked(ref)
  argv=[str(PY),'-B','-u',str(Q/'run_qa.py'),'run'];env=os.environ.copy()
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:env[key]='2'
  with(H/'qa_controller.log').open('x')as log:
   child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,env=env,start_new_session=True);identity=process_identity(child.pid);need(identity is not None,'ACTUAL_QA_CONTROLLER_IDENTITY');launch=dict(pid=child.pid,identity=list(identity),argv=argv,original_QA_total_topology_cap=1<<30,threads=2);save(H/'qa_controller.launch.json',launch);code=child.wait()
  exit=dict(pid=child.pid,identity=list(identity),native_exit=code,source='OWN_SUBPROCESS_WAIT');save(H/'qa_controller.exit.json',exit);evidence=qa_result(binding,launch,exit)
  save(H/'TERMINAL.json',dict(status='FIRSTBLOCK_ORIGINAL_QA_NATIVE0_WAIT_ROOT_NO_POST',producer=pin(H/'PRODUCER_COMPLETION_READBACK.json'),qa=evidence,controller_exit=pin(H/'qa_controller.exit.json'),root_adoption_written=False,posted=False,year_complete=False,formal_credit=0))
if __name__=='__main__':
 try:main()
 except BaseException as error:
  save(H/f'FAILED_{time.time_ns()}.json',dict(error=repr(error),retry=False,qa_or_producer_not_stopped_or_retried_here=True,root_adoption_written=False,posted=False));raise

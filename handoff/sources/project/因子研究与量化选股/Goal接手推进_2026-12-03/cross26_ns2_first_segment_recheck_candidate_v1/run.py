"""New check receipts for successful original producer; original private validator unchanged."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent

def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
BYP={}
def binding(y):
 assert y in ['2024','2025'];o=G/f'cross26_{y}_segmented_candidate_v1'
 # Separate interpreter calls for each year avoid canonical module mixing.
 sys.path.insert(0,str(o));return load(o/'binding.py','_frozen_private_recheck_'+y)

def preflight_release_only(B):
 for r in B.doc(B.pin(H/'RELEASE.json'))['pins']:B.checked(r)

def preflight(y):
 B=binding(y);preflight_release_only(B)
 p=H/y;cfg=B.doc(B.pin(p/'CONFIG.json'));vp=B.doc(cfg['validation_plan']);job=cfg['job'];q=B.doc(cfg['queue']);B.context(B.doc(job['plan']))
 old=B.doc(cfg['old_validation_plan']);B.need({k:v for k,v in vp.items()if k!='validation_invocation'}=={k:v for k,v in old.items()if k!='validation_invocation'},'NO_SCOPE_PAIRS_MATH_OR_COMPUTE_PROVENANCE_CHANGE')
 B.R.program_contract(vp,cfg['validation_plan']);e=B.doc(vp['exit']);l=B.doc(vp['launch']);B.need(e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT' and e['reason']is None and e['identity']==l['identity'] and e['pid']==l['pid'],'ORIGINAL_PRODUCER_NATIVE0_REUSED')
 B.need(B.doc(cfg['failed_check_exit'])['native_exit']==1 and not(Path(vp['validation_invocation']['target'])).exists() and not(p/'native').exists() and not(Path(job['directory'])/'COMPLETED.json').exists(),'PRESERVE_OLD_FAILED_CHECK_FRESH_TARGET')
 return B,cfg,vp

def run(y):
 B,cfg,vp=preflight(y);p=H/y;task=cfg['queue_scope']+'.first_segment.recheck';target=Path(vp['validation_invocation']['target']);argv=vp['validation_invocation']['expected_validation_argv']
 with(p/'run.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  # Restore exactly the original V6 CLI precondition omitted by the private wrapper.
  target.mkdir(exist_ok=False)
  f=B.C.supervisor_factory;f=FunctionType(f.__code__,f.__globals__|dict(H=p),f.__name__,f.__defaults__,f.__closure__);sup=f(G/'fiscal_partial_recovery/supervise.py');sup.EXACT_ARGV=argv
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  try:sup.phase(task,'check')
  except BaseException as e:B.C.save(p/'FAILED.json',dict(error=repr(e),retry=False,producer_recomputed=False));raise
  d=p/'native'/task;item=dict(proof=B.pin(target/'PAIR_VALIDATION.json'),validation_plan=cfg['validation_plan'],expected_validation_argv=argv,check_launch=B.pin(d/'check.launch.json'),check_exit=B.pin(d/'check.exit.json'))
  proof=B.validated_job(B.doc(cfg['queue']),cfg['job'],item);B.C.save(p/'CHECKED.json',dict(status='REAL_NEW_CHECK0_ORIGINAL_PRODUCER0_REUSED_WAIT_ROOT',validated_group=item,keys=proof['keys'],source_compute_exit=vp['exit'],old_failed_check=cfg['failed_check_exit'],formal_credit=0))

def publish_completed(y,root_adoption):
 # ROOT calls only after independent receipt adoption. No fabrication of a human approval.
 B=binding(y);p=H/y;checked=B.doc(B.pin(p/'CHECKED.json'));adopt=B.doc(root_adoption);B.need(adopt['status']=='ROOT_FIRST_SEGMENT_RECHECK_ADOPTED_NOT_FULL_SCOPE' and adopt['checked']==B.pin(p/'CHECKED.json') and adopt['year']==y,'EXACT_ROOT_RECHECK_ADOPTION')
 cfg=B.doc(B.pin(p/'CONFIG.json'));B.validated_job(B.doc(cfg['queue']),cfg['job'],checked['validated_group']);return B.C.save(Path(cfg['job']['directory'])/'COMPLETED.json',dict(status='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE',validated_group=checked['validated_group']))
if __name__=='__main__':
 assert len(sys.argv)==3 and sys.argv[1]in ['preflight','run']
 if sys.argv[1]=='preflight':B,c,v=preflight(sys.argv[2]);print(json.dumps(dict(status='RECHECK_METADATA_READY_NOT_CHECKED',year=sys.argv[2],producer_recomputed=False,expected_keys=c['job']['expected_keys'],samples=c['job']['sample_count'])))
 else:run(sys.argv[2])

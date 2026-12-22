from pathlib import Path
from types import FunctionType
import importlib.util,sys,time,json,fcntl,os
H=Path(__file__).resolve().parent;G=H.parent;I=G/'cross26_2023_orphan_input_check_v1'
s=importlib.util.spec_from_file_location('_original_composite_expected',G/'cross26_2013_2023_expected_composite_queue_v1/controller.py');C=importlib.util.module_from_spec(s);s.loader.exec_module(C)
def admission(y):
 assert y=='2023';root=C.doc(I/'ROOT_INPUT_ADOPTION.json');d=C.doc(I/'CHECK_RESULT.json');assert root['status']=='ROOT_ORPHAN2023_INPUT_ADOPTED_BY_NEW_ARRAY_CHECK0_ORIGINAL_PREPARE_EXIT_UNKNOWN'and root['result']==d and d['original_prepare_exit']is None
 N=I/'native/cross26.2023.orphan.input.check';l=C.doc(N/'check.launch.json');e=C.doc(N/'check.exit.json');assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['pid']==l['pid']==d['pid']and e['identity']==l['identity']
 for ref in [d['capsule'],d['input_qa'],d['root_structural_readback']]:C.checked(ref)
 return dict(mapping=dict(kind='ROOT_ORPHAN_INPUT_NEW_ARRAY_CHECK0_ORIGINAL_PREPARE_EXIT_UNKNOWN',root_adoption=C.pin(I/'ROOT_INPUT_ADOPTION.json'),check_launch=C.pin(N/'check.launch.json'),check_exit=C.pin(N/'check.exit.json'),original_prepare_exit=None),capsule=d['capsule'],input_qa=d['input_qa'])
def verify():
 C.verify()
 for r in C.doc(H/'RELEASE.json')['pins']:C.checked(r)
ns=vars(C).copy();ns.update(H=H,YEARS=('2023',))
for name,fn in vars(C).items():
 if isinstance(fn,FunctionType)and fn.__globals__ is vars(C):ns[name]=FunctionType(fn.__code__,ns,fn.__name__,fn.__defaults__,fn.__closure__)
ns.update(admission=admission,verify=verify,wait_input=lambda y,deadline: admission(y))
def main():
 assert sys.argv[1:]in[['preflight'],['run']];verify();a=admission('2023');ns['prepared_source']('2023',a);ns['promotion_function']('2023',a)
 if sys.argv[1]=='preflight':print('ORPHAN2023_SOURCE_ORACLE_PROMOTION_ADDRESS_FRONTDOOR_READY');return
 with(H/'queue.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  try:r=ns['run_year']('2023',time.monotonic()+14400);C.atomic(H/'TERMINAL.json',dict(status='ORPHAN2023_ORIGINAL_ORACLE_EXPECTED_PROMOTION0_WAIT_ROOT',receipt=r,original_prepare_exit=None,formal_credit=0))
  except BaseException as e:C.atomic(H/'FAILED.json',dict(error=repr(e),retry=False));raise
if __name__=='__main__':main()

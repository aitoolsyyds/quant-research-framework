from pathlib import Path
from types import FunctionType
import json,sys,os,fcntl
import entry as E
H=E.H
S=E.load(E.G/'cross26_2011_remaining_segments_v1/run.py','_existing_original_phase2020recovery');factory=FunctionType(S.phase_supervisor.__code__,S.phase_supervisor.__globals__|dict(H=H),S.phase_supervisor.__name__,S.phase_supervisor.__defaults__,S.phase_supervisor.__closure__)
if __name__=='__main__':
 assert sys.argv[1:]in [['preflight'],['run']];p=E.preflight()
 if sys.argv[1]=='preflight':print(json.dumps(p));raise SystemExit
 with(H/'run.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);sup=factory(E.G/'fiscal_partial_recovery/supervise.py')
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  try:
   for k in ['prepare','input_qa']:sup.EXACT_ARGV=[str(E.G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(H/'recover.py'),k,E.TASK];sup.phase(E.TASK,k)
  except BaseException as e:E.E.atomic(H/'FAILED.json',dict(error=repr(e),retry=False,formal_credit=0));raise
  E.E.atomic(H/'TERMINAL.json',dict(status='ISOLATED2020_ORIGINAL_INPUT_AND_QA_NATIVE0_WAIT_ROOT_CONSUMER_MAPPING_NOT_FACTOR',metadata_phase_reused=E.pin(H/'ORIGINAL_FAILURE_BINDING.json'),input_qa=E.pin(H/'INPUT_QA.json'),capsule=E.pin(H/'shared_market/INPUT_READY.json'),original_partial_not_reused=True,formal_credit=0))

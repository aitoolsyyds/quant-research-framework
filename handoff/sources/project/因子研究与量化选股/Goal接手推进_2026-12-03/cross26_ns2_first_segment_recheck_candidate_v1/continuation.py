"""Original run_segments with original validator-directory precondition restored."""
from pathlib import Path
import sys,json,os,fcntl,time
import run as A
H=A.H

def before_check(B,task,argv):
 B.need(argv[:4]==[str(B.G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(B.H/'pair_validation.py')],'EXACT_PRIVATE_VALIDATOR_DISPATCH')
 wrapper=Path(argv[-2]);ref=json.loads(wrapper.read_text());p=B.doc(ref);B.R.program_contract(p,ref);target=Path(argv[-1]);B.need(p['scope']['year'] in ['2024','2025'] and p['scope']['bucket']==0 and p['kind']=='NEW_NATIVE_SEGMENT' and str(target)==p['validation_invocation']['target'] and task==f"cross26.00.{p['scope']['year']}.segment."+wrapper.parent.name and target==wrapper.parent/'validation_output','EXACT_SCOPE_SEGMENT_FRESH_VALIDATION_TARGET')
 target.mkdir(exist_ok=False)

def run(y,selection_ref_file):
 B=A.binding(y);A.preflight_release_only(B);r=B.load(B.H/'runner.py','_frozen_runner_selection_'+y);ref=json.loads(Path(selection_ref_file).read_text());s=B.doc(ref);q=r.selection(s)
 first=Path(q['jobs'][0]['directory'])/'COMPLETED.json';B.need(first.exists(),'WAIT_ADOPTED_FIRST_RECHECK_COMPLETED');item=B.doc(B.pin(first))['validated_group'];B.validated_job(q,q['jobs'][0],item)
 with(B.H/'scope.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);sup=B.supervisor_factory(B.G/'fiscal_partial_recovery/supervise.py');phase=sup.phase
  def with_directory(task,kind):
   if kind=='check':before_check(B,task,sup.EXACT_ARGV)
   return phase(task,kind)
  sup.phase=with_directory
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  attempt=B.H/'attempts'/str(time.time_ns());attempt.mkdir(parents=True);B.C.save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=sup.process_identity(os.getpid()),selection=ref,runtime_argv=sys.orig_argv,recovery_program=B.pin(Path(__file__)),prior_first_segment= B.pin(first)))
  try:result=B.run_segments(s,sup);B.C.save(attempt/'TERMINAL.json',result)
  except BaseException as e:B.C.save(attempt/'FAILED.json',dict(error=repr(e),retry=False));raise
if __name__=='__main__':
 assert len(sys.argv)==3;run(sys.argv[1],sys.argv[2])

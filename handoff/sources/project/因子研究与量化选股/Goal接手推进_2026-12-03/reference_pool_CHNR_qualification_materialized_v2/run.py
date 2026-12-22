"""Original oneGiB/two-thread supervision for isolated arrays only."""
import os,signal,fcntl
from common import *

def main():
 for ref in doc(H/'CODE_RELEASE.json')['files']:checked(ref)
 assert not(H/'native').exists()and not(H/'MATERIALIZED_READY.json').exists()
 original=A.load('_chnr_materialize_reused_v2_supervisor',A.H/'run.py');original.H=H;m=original.supervisor()
 for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
 def stop(signum,frame):raise KeyboardInterrupt('CHNR_QUALIFICATION_MATERIALIZATION_STOP')
 for s in [signal.SIGTERM,signal.SIGINT]:signal.signal(s,stop)
 with(H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),task=TASK,rss_cap=1<<30,threads=2,code=pin(H/'CODE_RELEASE.json'),formal_credit=0))
  try:
   for phase in ['test','produce','check']:m.phase(TASK,phase)
   save(H/'TERMINAL.json',dict(status='ALL_NATIVE_PHASES0_ISOLATED_FULL_QUALIFICATION_TARGET_METADATA_ONLY',check=pin(H/'INDEPENDENT_CHECK.json'),deployed=False,formal_credit=0));print('PASS complete qualification materialization;not active')
  except BaseException as e:
   save(H/'TERMINAL_FAILED.json',dict(status='ACTUAL_MATERIALIZATION_FAILURE_PRESERVED',error_type=type(e).__name__,error=str(e),formal_credit=0));raise
if __name__=='__main__':main()

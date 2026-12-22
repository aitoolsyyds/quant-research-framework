"""Reuse v2 original native supervisor for targeted tests and source recheck only."""
import os,sys,signal,fcntl
import verify as V
A=V.A;H=V.H;TASK='chnr.type.extra.independent.sourcecheck.v3'
def main():
 for r in A.doc(H/'CODE_RELEASE.json')['files']:A.checked(r)
 assert not(H/'native').exists()and not(H/'ROOTCHECK.json').exists()
 original=A.load('_chnr_v3_reused_v2_supervisor',V.V/'run.py');original.H=H;m=original.supervisor()
 for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
 def stop(signum,frame):raise KeyboardInterrupt('CHNR_V3_SOURCECHECK_STOP')
 for s in [signal.SIGTERM,signal.SIGINT]:signal.signal(s,stop)
 with(H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);A.save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),task=TASK,code=A.pin(H/'CODE_RELEASE.json'),rss_cap=1<<30,threads=2,reproduce=False))
  try:
   for kind in ['test','check']:m.phase(TASK,kind)
   A.save(H/'TERMINAL.json',dict(status='TARGETED_NATIVE_TEST_AND_SOURCECHECK0_NO_REPRODUCE_NO_DEPLOY',rootcheck=A.pin(H/'ROOTCHECK.json'),formal_credit=0));print('PASS v3 targeted/sourcecheck;v2 immutable')
  except BaseException as e:
   A.save(H/'TERMINAL_FAILED.json',dict(status='ACTUAL_V3_FAILURE_PRESERVED',error_type=type(e).__name__,error=str(e),formal_credit=0));raise
if __name__=='__main__':main()

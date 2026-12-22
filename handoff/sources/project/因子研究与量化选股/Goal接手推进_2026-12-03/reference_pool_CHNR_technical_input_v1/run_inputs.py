"""Reuse original native supervisor, changing only bound child script and1GiB cap."""
import ast,os,signal,fcntl
from source_controls import *
def supervisor():
 ref=doc(H/'SOURCE_PINS.json')['supervisor_code'];m=load(ref,'_chnr_input_original_supervisor');m.HERE=H;raw=checked(ref).read_text();f,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];code=ast.get_source_segment(raw,f);a="cap=(3 if kind=='compute' else 2)*(1<<30)";b="str(HERE/'recover.py')";assert code.count(a)==code.count(b)==1;code=code.replace(a,'cap=1<<30').replace(b,"str(HERE/'dispatch.py')");exec(compile(code,str(ref['path'])+':input_only_oneGiB','exec'),vars(m));assert m.HERE==H and callable(m.process_identity)and callable(m.group_rss);return m

def main():
 for ref in doc(H/'CODE_RELEASE.json')['files']:checked(ref)
 assert not(H/'native').exists()and not(H/'PREPARED.json').exists();m=supervisor()
 for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
 def stop(signum,frame):raise KeyboardInterrupt('CHNR_INPUT_STOP')
 for s in [signal.SIGTERM,signal.SIGINT]:signal.signal(s,stop)
 with(H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),task=TASK,code=pin(H/'CODE_RELEASE.json'),rss_cap=1<<30,threads=2,factor_execution_allowed=False))
  try:
   for phase in ['test','prepare','check']:m.phase(TASK,phase)
   save(H/'TERMINAL.json',dict(status='INPUT_ONLY_THREE_NATIVE_PHASES0_WAIT_ROOT',input_complete=pin(H/'INPUT_COMPLETE.json'),qa=pin(H/'SOURCE_QA.json'),formal_credit=0));print('PASS one-native input/QA only;no factor')
  except BaseException as e:
   save(H/'TERMINAL_FAILED.json',dict(status='ACTUAL_INPUT_PHASE_FAILURE_PRESERVED',error_type=type(e).__name__,error=str(e),formal_credit=0));raise
if __name__=='__main__':main()

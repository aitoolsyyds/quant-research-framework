"""Original bounded native phase supervision; candidate evidence only."""
import ast,os,sys,signal,fcntl
from adapter import H,G,pin,doc,checked,save,load,admission
TASK='chnr.type.evidence.isolated.qualification'
def supervisor():
 p=G/'fiscal_partial_recovery/supervise.py';m=load('_chnr_original_native_supervisor',p);m.HERE=H
 node,=[n for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];src=ast.get_source_segment(p.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert src.count(old)==1
 exec(compile(src.replace(old,'cap=1<<30'),str(p)+':chnr_oneGiB','exec'),vars(m));assert all(callable(m.phase.__globals__.get(n))for n in ['process_identity','group_rss']);return m

def preflight():
 for ref in doc(H/'CODE_RELEASE.json')['files']:checked(ref)
 e=admission();m=supervisor();assert not(H/'native').exists()and not(H/'DIFFERENCE_READY.json').exists()and not(H/'TEST_RESULT.json').exists()
 return dict(status='FRESH_ISOLATED_QUALIFICATION_CANDIDATE_PREFLIGHT',evidence=e,rss_cap=1<<30,threads=2,timeout=7200,source_code=pin(H/'CODE_RELEASE.json'),source_pins=pin(H/'SOURCE_PINS.json'),factor_calls=0,qualification_deployed=False)
def main():
 assert sys.argv[1:]in[['preflight'],['run']]
 r=preflight()
 if sys.argv[1]=='preflight':save(H/'PREFLIGHT.json',r);print('PASS metadata/code/native interfaces;no qualification evaluation');return
 for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
 m=supervisor()
 def stop(signum,frame):raise KeyboardInterrupt('CHNR_CANDIDATE_STOP')
 for s in [signal.SIGTERM,signal.SIGINT]:signal.signal(s,stop)
 with(H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),task=TASK,preflight=r))
  try:
   for phase in ['test','produce','check']:m.phase(TASK,phase)
   save(H/'TERMINAL.json',dict(status='QUALIFICATION_CANDIDATE_ALL_NATIVE_PHASES0_WAIT_ROOT_NO_DEPLOYMENT',independent_check=pin(H/'INDEPENDENT_CHECK.json'),formal_credit=0));print('PASS isolated candidate;not deployed')
  except BaseException as e:
   save(H/'TERMINAL_FAILED.json',dict(status='ACTUAL_CANDIDATE_FAILURE_RETAINED_NO_RETRY',error_type=type(e).__name__,error=str(e),formal_credit=0));raise
if __name__=='__main__':main()

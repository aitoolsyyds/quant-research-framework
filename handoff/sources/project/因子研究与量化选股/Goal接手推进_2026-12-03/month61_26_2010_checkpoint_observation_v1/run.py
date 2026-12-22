import os,fcntl,signal
from month26_context import *
from month26_collect import collect

def recover():
 p,node=metadata();control=H/'native_runs'/ID;control.mkdir(parents=True,exist_ok=False);m=load(PIPE/'tech265_capacity_native_run_v1/run_once.py','_checkpoint_original_supervisor');m.ID=ID;m.ATTEMPT=2;m.HERE=control
 for sig in [signal.SIGINT,signal.SIGHUP,signal.SIGTERM]:signal.signal(sig,m.stop)
 raw=(PIPE/'tech265_capacity_native_run_v1/run_once.py').read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,fn);assert code.count('"fresh"')==2;exec(compile(code.replace('"fresh"',"'checkpoint'"),'<original_phase_actual_checkpoint_mode>','exec'),vars(m))
 for phase in ['compute','check']:
  for r in node['task']['inputs']:checked(r)
  with(control/(phase+'.lock')).open('x')as lease:
   fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,phase,lease.fileno())
 save(control/'TERMINAL.json',dict(status='NATIVE_COMPUTE_CHECK0_PENDING_ROOT_GC_ADOPTION',scope=ID,old_adapter_exit=-15,old_supervisor_exit_observed=True,official_write=False));proof=collect();save(H/'VERIFIED_RECOVERY.json',proof)

def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','recover'];mode=sys.argv[1]
 if mode=='preflight':metadata();assembled();print('CHECKPOINT2_RETAINED3538_MISSING25559_OBSERVATION_NO_COMPUTE');return
 with(H/'recovery.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
  save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.argv),code_release=pin(H/'CODE_RELEASE.json'),old_failure_binding=pin(H/'CHECKPOINT_RETAINED.json')));recover()
if __name__=='__main__':main()

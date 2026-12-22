"""Original native adapter checkpoint attempt2; no scheduler/ledger writes."""
import ast,importlib.util,sys,os,signal,fcntl
from recovery_common import *

def native_supervisor():
 source=PIPE/'tech265_capacity_native_run_v1/run_once.py';s=importlib.util.spec_from_file_location('_month61_checkpoint2_original_native',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
 m.ID=ID;m.ATTEMPT=2;m.HERE=H/'native_run'
 node,=[n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];code=ast.get_source_segment(source.read_text(),node)
 need(code.count('"fresh"')==2,'EXACT_NATIVE_CHECKPOINT_MODE_ADAPTATION');code=code.replace('"fresh"','"checkpoint"')
 exec(compile(code,str(source)+':EXPLICIT_CHECKPOINT_MODE_ONLY','exec'),vars(m));return m

def main():
 need(sys.argv[1:]in[['preflight'],['run']],'EXACT_CLI')
 if sys.argv[1]=='preflight':r=preflight();(H/'PREFLIGHT.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps(r,ensure_ascii=False));return
 node,_=verify();before=preflight();m=native_supervisor();m.HERE.mkdir(exist_ok=False)
 for signum in [signal.SIGINT,signal.SIGHUP,signal.SIGTERM]:signal.signal(signum,m.stop)
 old=doc(OLD/(ID+'.native_run/COMPUTE_WAIT.json'))
 need(m.process_identity(old['adapter_pid'])!=(old['supervisor_pgid'],old['adapter_start_identity']),'OLD_ADAPTER_STILL_LIVE')
 with (H/'recovery.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),runtime_identity=node['identity'],logical_identity=node['logical_task_identity'],preflight=before,legacy_scheduler_changed=False))
  try:
   for phase in ['compute','check']:
    for r in node['task']['inputs']+node['code_pins']:checked(r)
    with (m.HERE/(phase+'.lock')).open('x')as own:
     fcntl.flock(own,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,phase,own.fileno())
   save(H/'TERMINAL.json',dict(status='ACTUAL_CHECKPOINT2_COMPUTE_CHECK_NATIVE0_PENDING_ROOT_RECOVERY_ADOPTION',runtime_identity=node['identity'],logical_identity=node['logical_task_identity'],legacy_scheduler_changed=False,official_post=False))
  except BaseException as exc:
   save(H/'TERMINAL_FAILED.json',dict(status='FAILED_RECOVERY_PRESERVED_NO_RETRY',error_type=type(exc).__name__,error=str(exc),legacy_scheduler_changed=False,official_post=False));raise
if __name__=='__main__':main()

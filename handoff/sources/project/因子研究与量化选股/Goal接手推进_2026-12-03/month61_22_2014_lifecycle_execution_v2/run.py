"""Original native adapter checkpoint attempt2; no scheduler/ledger writes."""
import ast,importlib.util,sys,os,signal,fcntl
from recovery_common import *
sys.path.insert(0,str(PIPE/"scheduler_v2"))
from processes import process_identity
import processes as registered_processes
need(Path(registered_processes.__file__).resolve()==PIPE/"scheduler_v2/processes.py","EXACT_REGISTERED_PROCESSES_MODULE")

def native_supervisor():
 source=PIPE/'tech265_capacity_native_run_v1/run_once.py';s=importlib.util.spec_from_file_location('_month61_checkpoint2_original_native',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
 m.ID=ID;m.ATTEMPT=2;m.HERE=H/'native_run'
 node,=[n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];code=ast.get_source_segment(source.read_text(),node)
 need(code.count('"fresh"')==2,'EXACT_NATIVE_CHECKPOINT_MODE_ADAPTATION');code=code.replace('"fresh"','"checkpoint"')
 exec(compile(code,str(source)+':EXPLICIT_CHECKPOINT_MODE_ONLY','exec'),vars(m));return m

def validate_interfaces(m):
 need(all(callable(getattr(m,name,None))for name in ["phase","stop"]),"ORIGINAL_NATIVE_SUPERVISOR_INTERFACE")
 need(all(callable(m.phase.__globals__.get(name))for name in ["spawn","group_rss","worker_limit","launch_proof","completion_proof","terminal_proof","write_marker"]),"ORIGINAL_PHASE_GLOBAL_INTERFACES")
 need(callable(process_identity)and process_identity is registered_processes.process_identity,"EXPLICIT_PROCESS_IDENTITY_INTERFACE")
 return ["phase","stop","registered_processes.process_identity","original_phase_global_interfaces"]

def main():
 need(sys.argv[1:]in[['preflight'],['run']],'EXACT_CLI')
 if sys.argv[1]=='preflight':m=native_supervisor();interfaces=validate_interfaces(m);r=preflight();r['native_interfaces_checked']=interfaces;(H/'PREFLIGHT.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps(r,ensure_ascii=False));return
 node,_=verify();before=preflight();m=native_supervisor();validate_interfaces(m)
 for signum in [signal.SIGINT,signal.SIGHUP,signal.SIGTERM]:signal.signal(signum,m.stop)
 old=doc(OLD/(ID+'.native_run/COMPUTE_WAIT.json'))
 need(process_identity(old['adapter_pid'])!=(old['supervisor_pgid'],old['adapter_start_identity']),'OLD_ADAPTER_STILL_LIVE')
 need(process_identity(old['supervisor_pid'])!=(old['supervisor_pgid'],old['supervisor_start_identity']),'OLD_SUPERVISOR_STILL_LIVE')
 m.HERE.mkdir(exist_ok=False)
 with (H/'recovery.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),runtime_identity=node['identity'],logical_identity=node['logical_task_identity'],preflight=before,legacy_scheduler_changed=False))
  try:
   for phase in ['compute','check']:
    for r in node['task']['inputs']+node['code_pins']:checked(r)
    with (m.HERE/(phase+'.lock')).open('x')as own:
     fcntl.flock(own,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,phase,own.fileno())
   save(H/'TERMINAL.json',dict(status='ACTUAL_CHECKPOINT2_COMPUTE_CHECK_NATIVE0_PENDING_ROOT_RECOVERY_ADOPTION',runtime_identity=node['identity'],logical_identity=node['logical_task_identity'],legacy_scheduler_changed=False,official_post=False))
  except BaseException as exc:
   save(H/'TERMINAL_FAILED.json',dict(status='FAILED_RECOVERY_PRESERVED_NO_RETRY',error_type=type(exc).__name__,error=str(exc),legacy_scheduler_changed=False,official_post=False));raise
if __name__=='__main__':main()

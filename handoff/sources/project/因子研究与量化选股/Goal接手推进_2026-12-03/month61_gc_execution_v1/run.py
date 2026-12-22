import ast,fcntl,signal,sys,os,time
from gc_common import *
from collect import collect_scope
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity

def supervisor(scope,node):
 import importlib.util
 p=PIPE/'tech265_capacity_native_run_v1/run_once.py';s=importlib.util.spec_from_file_location('_generic_month61_original_native',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.ID=scope;m.ATTEMPT=node['attempt'];m.HERE=H/'native_runs'/scope
 n,=[n for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];code=ast.get_source_segment(p.read_text(),n);need(code.count('"fresh"')==2,'EXACT_NATIVE_MODE_PARAMETERS');code=code.replace('"fresh"',repr(node['mode']))
 exec(compile(code,str(p)+':generic_actual_mode','exec'),vars(m));need(all(callable(getattr(m,x,None))for x in ['phase','stop'])and callable(process_identity),'ACTUAL_NATIVE_INTERFACES');return m

def scope_front(scope,node):
 out=output(scope);a=node['attempt']
 for phase in ['compute','check']:need(not(STATE/'attempts'/scope/f'{phase}-{a:03d}').exists(),'UNOWNED_OR_FAILED_TARGET_ATTEMPT_PRESERVED')
 if node['mode']=='fresh':need(not out.exists()and not(STATE/'attempts'/scope).exists()and not(OLD/(scope+'.native_run')).exists(),'EXACT_UNATTEMPTED_SCOPE')
 else:
  keep=doc(H/'CHECKPOINT_RETAINED.json');need(keep['scope']==scope,'EXACT_FAILED_SCOPE')
  old=doc(OLD/(scope+'.native_run/COMPUTE_WAIT.json'));need(process_identity(old['adapter_pid'])!=(old['supervisor_pgid'],old['adapter_start_identity'])and process_identity(old['supervisor_pid'])!=(old['supervisor_pgid'],old['supervisor_start_identity']),'OLD_FAILED_WORKER_STILL_LIVE')
  for ref in keep['pins']:checked(ref)
  need(not(out/'producer_attempts'/f'{a:03d}').exists(),'CHECKPOINT_ATTEMPT_OCCUPIED')
  for info in keep['pending']:need(Path(info['path']).is_dir()and sorted((str(p),p.stat().st_size)for p in Path(info['path']).rglob('*')if p.is_file())==[tuple(x)for x in info['files']],'PENDING_PRESERVED_NOT_SUCCESS')

def preflight():
 manifest=verify_code();audit=doc(AUDIT);need([r['scope']for r in manifest['jobs']]==[r['scope']for r in audit['jobs']],'EXACT_AUDITED_ORDER');need(sum(r['keys']for r in manifest['jobs'])==18272428,'EXACT_KEYS');modes={}
 for r in manifest['jobs']:
  n,old=job(r['scope']);scope_front(r['scope'],n);supervisor(r['scope'],n);modes[n['mode']]=modes.get(n['mode'],0)+1
 return dict(status='ROOT627_SCOPE_RUNTIME_GC_METADATA_PREFLIGHT_NO_NATIVE_STARTED',scopes=627,keys=18272428,modes=modes,checkpoint_first=manifest['jobs'][0]['scope'],shared_ledger_written=False,native_started=False)

def main():
 need(sys.argv[1:]in[['preflight'],['run']],'EXACT_CLI')
 if sys.argv[1]=='preflight':r=preflight();(H/'PREFLIGHT.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps(r));return
 manifest=verify_code();(H/'scope_leases').mkdir(exist_ok=True);(H/'native_runs').mkdir(exist_ok=True);(H/'verified').mkdir(exist_ok=True)
 with (H/'queue.lock').open('a')as queue:
  fcntl.flock(queue,fcntl.LOCK_EX|fcntl.LOCK_NB);attempt=H/'attempts'/f'{time.time_ns()}_{os.getpid()}';attempt.mkdir(parents=True);save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),release=pin(H/'RELEASE.json')));completed=[];failed=[]
  def stop(s,f):raise KeyboardInterrupt('OWN_GC_QUEUE_STOPPED')
  for sig in [signal.SIGINT,signal.SIGHUP,signal.SIGTERM]:signal.signal(sig,stop)
  for r in manifest['jobs']:
   scope=r['scope'];node,_=job(scope);control=H/'native_runs'/scope
   if(control/'TERMINAL.json').exists():
    proof=collect_scope(scope);need(proof['eligible'],'PASSED_SCOPE_REPLAY');completed.append(scope);continue
   if(control/'TERMINAL_FAILED.json').exists():failed.append(scope);continue
   with (H/'scope_leases'/(scope+'.lock')).open('a')as lease:
    fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);scope_front(scope,node);m=supervisor(scope,node);control.mkdir(exist_ok=False)
    try:
     for phase in ['compute','check']:
      for ref in node['task']['inputs']+node['code_pins']:checked(ref)
      with (control/(phase+'.lock')).open('x')as nativelease:
       fcntl.flock(nativelease,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,phase,nativelease.fileno())
     save(control/'TERMINAL.json',dict(status='NATIVE_COMPUTE_CHECK0_PENDING_ROOT_GC_ADOPTION',scope=scope,runtime_identity=node['identity'],logical_identity=node['logical_task_identity'],official_write=False));proof=collect_scope(scope);save(H/'verified'/(scope+'.json'),proof);completed.append(scope)
    except BaseException as exc:
     save(control/'TERMINAL_FAILED.json',dict(status='SCOPE_NATIVE_FAILURE_PRESERVED_NO_RETRY',scope=scope,error_type=type(exc).__name__,error=str(exc),official_write=False));failed.append(scope)
     # Isolate one actual resource failure; code/pin/identity faults stop lane.
     exits=[doc(p)for p in (STATE/'attempts'/scope).glob('*-*/exit.json')if p.parent.name.endswith(f'{node["attempt"]:03d}')]
     resource=any(e.get('reason')in['WORKER_GROUP_RSS_CAP','TIMEOUT','OUTPUT_DISK_CAP','RESOURCE_OR_TIME_LIMIT']for e in exits)
     if isinstance(exc,KeyboardInterrupt)or not resource or len(failed)>=2:
      save(attempt/'TERMINAL_STOPPED.json',dict(status='PARTIAL_STOPPED_FOR_REVIEW',completed=completed,failed=failed,official_write=False));raise
    temp=H/'PROGRESS.next.json';temp.write_text(json.dumps(dict(completed=completed,failed=failed,scopes=len(completed),keys=sum(x['keys']for x in manifest['jobs']if x['scope']in completed),formal_credit=0,official_write=False),indent=2));os.replace(temp,H/'PROGRESS.json')
  save(attempt/'TERMINAL.json',dict(status='ALL_SCOPES_NATIVE_CHECKED_WAIT_ROOT_POST'if not failed else'PARTIAL_NATIVE_FAILURES_PRESERVED',completed=completed,failed=failed,formal_credit=0,official_write=False))
if __name__=='__main__':main()

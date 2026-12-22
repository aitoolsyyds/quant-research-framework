import os,fcntl,signal
from checkpoint_context_v1 import *
from checkpoint_collect_v1 import collect

def recover():
 p,node=metadata();control=H/'native_runs'/ID;control.mkdir(parents=True,exist_ok=False);m=load(PIPE/'tech265_capacity_native_run_v1/run_once.py','_checkpoint_original_supervisor');m.ID=ID;m.ATTEMPT=2;m.HERE=control
 for sig in [signal.SIGINT,signal.SIGHUP,signal.SIGTERM]:signal.signal(sig,m.stop)
 raw=(PIPE/'tech265_capacity_native_run_v1/run_once.py').read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,fn);assert code.count('"fresh"')==2;exec(compile(code.replace('"fresh"',"'checkpoint'"),'<original_phase_actual_checkpoint_mode>','exec'),vars(m))
 for phase in ['compute','check']:
  for r in node['task']['inputs']:checked(r)
  with(control/(phase+'.lock')).open('x')as lease:
   fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,phase,lease.fileno())
 save(control/'TERMINAL.json',dict(status='NATIVE_COMPUTE_CHECK0_PENDING_ROOT_GC_ADOPTION',scope=ID,old_adapter_exit=1,old_supervisor_exit_observed=False,official_write=False));proof=collect();save(H/'VERIFIED_RECOVERY.json',proof)

def continue_original():
 p=doc(H/'PLAN.json');sys.path.insert(0,str(GC));m=load(GC/'run.py','_original_gc_future576');full=m.verify_code();wanted=set(p['future_scopes']);projected=full|dict(jobs=[j for j in full['jobs']if j['scope']in wanted]);assert len(projected['jobs'])==576 and [j['scope']for j in projected['jobs']]==p['future_scopes']
 for j in projected['jobs']:assert not list((STATE/'attempts'/j['scope']).glob('compute-*')),'FUTURE_ALREADY_ATTEMPTED'
 save(H/'CONTINUATION_BINDING.json',dict(pid=os.getpid(),private_run=pin(H/'run.py'),private_code_release=pin(H/'CODE_RELEASE.json'),original_manifest=pin(GC/'NODE_MANIFEST.json'),future_scopes=p['future_scopes'],unresolved_prior_resource_failures_seeded=p['unresolved_resource_failure_scopes'],projection_only=True,original_task_nodes_entries_unchanged=True,official_write=False))
 tree=ast.parse((GC/'run.py').read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='main');sites=[n for n in ast.walk(fn)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='failed'for t in n.targets)and isinstance(n.value,ast.List)and not n.value.elts];assert len(sites)==1;sites[0].value=ast.List(elts=[ast.Constant(x)for x in p['unresolved_resource_failure_scopes']],ctx=ast.Load());ast.fix_missing_locations(fn);ns=vars(m)|dict(verify_code=lambda:projected);exec(compile(ast.Module(body=[fn],type_ignores=[]),'<original_future576_preserved_failure_budget>','exec'),ns);oldargv=sys.argv
 try:sys.argv=[str(GC/'run.py'),'run'];ns['main']()
 finally:sys.argv=oldargv

def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','recover','recover_then_continue'];mode=sys.argv[1]
 if mode=='preflight':metadata();assembled();print('CHECKPOINT2_RETAINED12993_MISSING22082_NO_COMPUTE');return
 with(H/'recovery.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
  save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.argv),code_release=pin(H/'CODE_RELEASE.json'),old_orphan_binding=pin(H/'CHECKPOINT_RETAINED.json')));recover()
  if mode=='recover_then_continue':continue_original()
if __name__=='__main__':main()

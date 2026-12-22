from recovery_context_v2 import *
import fcntl,os
from recovery_collect_v2 import collect

def check():
 p,node=metadata();retained_compute();(H/'control').mkdir(exist_ok=False);m=load(PIPE/'tech265_capacity_native_run_v1/run_once.py','_original_month_check_supervisor');m.ID=ID;m.ATTEMPT=3;m.HERE=H/'control'
 assert callable(m.phase)
 with (H/'control/check.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,'check',lease.fileno())
 save(H/'control/TERMINAL.json',dict(status='NATIVE_COMPUTE_CHECK0_PENDING_ROOT_GC_ADOPTION',scope=ID,retained_compute=1,new_check=3,official_write=False));proof=collect();save(H/'VERIFIED_RECOVERY.json',proof);return proof

def continue_original():
 p=doc(H/'PLAN.json');sys.path.insert(0,str(GC));m=load(GC/'run.py','_original_gc_remaining578');full=m.verify_code();wanted=set(p['future_scopes']);projected=full|dict(jobs=[j for j in full['jobs']if j['scope']in wanted]);assert [j['scope']for j in projected['jobs']]==p['future_scopes']and len(projected['jobs'])==578
 for job in projected['jobs']:assert not list((STATE/'attempts'/job['scope']).glob('compute-*')),'FUTURE_SCOPE_ALREADY_ATTEMPTED'
 from types import FunctionType
 save(H/'CONTINUATION_BINDING.json',dict(pid=os.getpid(),original_run=pin(GC/'run.py'),private_run=pin(H/'run.py'),private_code_release=pin(H/'CODE_RELEASE.json'),original_manifest=pin(GC/'NODE_MANIFEST.json'),future_scopes=p['future_scopes'],projection_only=True,unresolved_prior_resource_failures_seeded=p['unresolved_resource_failure_scopes'],original_task_nodes_entries_unchanged=True,official_write=False))
 tree=ast.parse((GC/'run.py').read_text());fn=next(x for x in tree.body if isinstance(x,ast.FunctionDef)and x.name=='main');sites=[x for x in ast.walk(fn)if isinstance(x,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='failed'for t in x.targets)and isinstance(x.value,ast.List)and not x.value.elts];assert len(sites)==1
 sites[0].value=ast.List(elts=[ast.Constant(x)for x in p['unresolved_resource_failure_scopes']],ctx=ast.Load());ast.fix_missing_locations(fn);ns=vars(m)|dict(verify_code=lambda:projected);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(GC/'run.py')+':future578_with_unresolved_prior_resource_failure_preserved','exec'),ns);run=ns['main'];before=sys.argv
 try:sys.argv=[str(GC/'run.py'),'run'];run()
 finally:sys.argv=before

def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','check','check_then_continue'];mode=sys.argv[1]
 if mode=='preflight':p,node=metadata();retained_compute();assembled();print('CHECK003_OVER_REAL_COMPUTE001_METADATA_ONLY_578_CONTINUATION_NO_COMPUTE');return
 with (H/'recovery.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);check()
  if mode=='check_then_continue':continue_original()
if __name__=='__main__':main()

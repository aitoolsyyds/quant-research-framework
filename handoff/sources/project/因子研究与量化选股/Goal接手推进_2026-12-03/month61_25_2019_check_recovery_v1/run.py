from common import *
import fcntl,os
from collect import collect

def check():
 p,node=metadata();retained_compute();(H/'control').mkdir(exist_ok=False);m=load(PIPE/'tech265_capacity_native_run_v1/run_once.py','_original_month_check_supervisor');m.ID=ID;m.ATTEMPT=2;m.HERE=H/'control'
 assert callable(m.phase)
 with (H/'control/check.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m.phase(STATE,node,'check',lease.fileno())
 save(H/'control/TERMINAL.json',dict(status='NATIVE_COMPUTE_CHECK0_PENDING_ROOT_GC_ADOPTION',scope=ID,retained_compute=1,new_check=2,official_write=False));proof=collect();save(H/'VERIFIED_RECOVERY.json',proof);return proof

def continue_original():
 p=doc(H/'PLAN.json');sys.path.insert(0,str(GC));m=load(GC/'run.py','_original_gc_remaining578');full=m.verify_code();wanted=set(p['future_scopes']);projected=full|dict(jobs=[j for j in full['jobs']if j['scope']in wanted]);assert [j['scope']for j in projected['jobs']]==p['future_scopes']and len(projected['jobs'])==578
 for job in projected['jobs']:assert not list((STATE/'attempts'/job['scope']).glob('compute-*')),'FUTURE_SCOPE_ALREADY_ATTEMPTED'
 from types import FunctionType
 save(H/'CONTINUATION_BINDING.json',dict(pid=os.getpid(),original_run=pin(GC/'run.py'),private_run=pin(H/'run.py'),private_code_release=pin(H/'CODE_RELEASE.json'),original_manifest=pin(GC/'NODE_MANIFEST.json'),future_scopes=p['future_scopes'],projection_only=True,original_task_nodes_entries_unchanged=True,official_write=False))
 run=FunctionType(m.main.__code__,vars(m)|dict(verify_code=lambda:projected));before=sys.argv
 try:sys.argv=[str(GC/'run.py'),'run'];run()
 finally:sys.argv=before

def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','check','check_then_continue'];mode=sys.argv[1]
 if mode=='preflight':p,node=metadata();retained_compute();assembled();print('CHECK002_OVER_REAL_COMPUTE001_METADATA_ONLY_578_CONTINUATION_NO_COMPUTE');return
 with (H/'recovery.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);check()
  if mode=='check_then_continue':continue_original()
if __name__=='__main__':main()

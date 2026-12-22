"""Sequential original native phases; one attempt, exact evidence-only resume."""
from pathlib import Path
import ast,fcntl,importlib.util,json,os,sys
import api
HERE=Path(__file__).resolve().parent;SOURCE=HERE.parent/'fiscal_partial_recovery/supervise.py'
def phase(scope,task,kind):
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
 sp=importlib.util.spec_from_file_location('_finite_queue_original_supervise',SOURCE);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=scope
 text=SOURCE.read_text();node=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(text,node);cap="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert code.count(cap)==code.count(rss)==1
 sys.path.insert(0,str(HERE.parent/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss
 exec(compile(code.replace(cap,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),str(SOURCE)+':finite_queue_total1GiB','exec'),vars(m));m.phase(task,kind)
 e=api.doc(scope/'native'/task/(kind+'.exit.json'));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None,'NATIVE_PHASE_FAILED'
def main():
 assert len(sys.argv)==2 and sys.argv[1]in['prepare','run','test'];mode=sys.argv[1];plan=api.doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+api.doc(HERE/'CODE_RELEASE.json')['pins']:api.checked(ref)
 if mode=='test':
  ids=[s for g in plan['groups']for s in g['sources']];pairs=[tuple(p)for g in plan['groups']for p in g['component_pairs']];assert len(ids)==len(set(ids))==188 and len(pairs)==len(set(pairs))==209 and len(plan['groups'])==25
  for g in plan['groups'][1:]:api.bound(HERE/'scopes'/g['id'])
  print('METADATA_AST_BIND25_GROUPS188_SOURCES209_COMPONENTS_OK_NO_FACTOR');return
 with (HERE/'QUEUE.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  if mode=='prepare':
   assert not(HERE/'native/finite.queue.prepare/prepare.launch.json').exists(),'NO_RETRY';phase(HERE,'finite.queue.prepare','prepare');return
  try:
   prep=api.doc(HERE/'PREPARED.json');e=api.doc(HERE/'native/finite.queue.prepare/prepare.exit.json');assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['pid']==prep['pid']
   receipts=[]
   for g in plan['groups'][1:]:
    p=HERE/'scopes'/g['id'];launch=p/'native'/g['task']/'compute.launch.json'
    if launch.exists():record=api.phase_evidence(p,g)
    else:phase(p,g['task'],'compute');record=api.phase_evidence(p,g)
    receipts.append(record);(HERE/'PROGRESS.json').write_text(json.dumps(dict(status='PARTIAL_FINITE_GROUPS_ONLY',completed_new_groups=len(receipts),reused_first8=plan['adopted_first8'],records=receipts),ensure_ascii=False,indent=2)+'\n')
   if not(HERE/'native/finite.queue.aggregate/aggregate.launch.json').exists():phase(HERE,'finite.queue.aggregate','aggregate')
   e=api.doc(HERE/'native/finite.queue.aggregate/aggregate.exit.json');assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT';api.checked(api.doc(HERE/'AGGREGATED.json')['commit']);api.save(HERE/'TERMINAL.json',dict(status='FINITE188_COMPONENT209_ONE_DAY_ONLY_COMPLETE',aggregate=api.pin(HERE/'AGGREGATED.json'),full265_complete=False,formal_credit=0))
  except BaseException as exc:
   if not(HERE/'FAILED.json').exists():api.save(HERE/'FAILED.json',dict(status='FAILED_REQUIRES_ROOT_REVIEW_NO_AUTOMATIC_RETRY',error=repr(exc)));raise
if __name__=='__main__':main()

from pathlib import Path
import sys,json,time,os,fcntl,ast,importlib.util,hashlib
HERE=Path(__file__).resolve().parent;BASE=HERE.parent
sys.path.insert(0,str(BASE.parent/'本地自动流水线_2026-12-03/scheduler_v2'))
from processes import process_identity
def save(name,value):
 with (HERE/name).open('x') as f:json.dump(value,f,ensure_ascii=False,indent=2)
def main():
 assert sys.argv[1:]==['run']
 for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
 owner=json.loads((BASE/'fam_calendar_lag_full_execution_v1/LAUNCH.json').read_text())
 with (HERE/'follow.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  save('WAITING.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),owner=owner,formal_credit=0))
  while True:
   actual=process_identity(owner['pid'])
   if actual is None:break
   assert actual==tuple(owner['identity']),'OWNER_PID_REUSED'
   time.sleep(10)
  assert (BASE/'fam_calendar_lag_full_execution_v1/TERMINAL.json').exists(),'ORIGINAL_OWNER_EXIT_WITHOUT_TERMINAL'
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[name]='2'
  path=BASE/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_fam_full_collector_original_phase',path);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=path.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(path)+':collector_1GiB','exec'),vars(s))
  s.phase('fam.calendar.lag.full.collection','collect')
  assert (BASE/'fam_calendar_lag_full_collection_v1/COLLECTION.json').exists()
  save('TERMINAL.json',dict(status='FULL_COLLECTION_NATIVE0_PENDING_ROOT_ADOPTION',formal_credit=0,final_factor_certified=False,goal_completed=False))
if __name__=='__main__':main()

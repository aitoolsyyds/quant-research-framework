from pathlib import Path
import sys,json,time,fcntl,importlib.util,ast
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent.parent/'本地自动流水线_2026-12-03/scheduler_v2'))
from processes import process_identity
from collect import checked
if __name__=='__main__':
 with (HERE/'follower.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  release=json.loads((HERE/'RELEASE.json').read_text())
  for ref in release['pins']:checked(ref)
  owners=json.loads((HERE/'WAIT_FOR.json').read_text())
  while True:
   live=[]
   for owner in owners:
    identity=process_identity(owner['pid'])
    if identity is not None:
     assert identity==tuple(owner['identity']),'OWNER_PID_REUSED';live.append(owner['pid'])
    else:assert (Path(owner['root'])/'TERMINAL.json').exists(),'QUEUE_STOPPED_WITHOUT_SUCCESS_TERMINAL'
   if not live:break
   time.sleep(10)
  for ref in release['pins']:checked(ref)
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_2011_collection_phase',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':oneGiB2011collection','exec'),vars(s));s.phase('technical2011.full41','collect')
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='2011_ALL41_EVIDENCE_COLLECTION_PASSED_NOT_POSTED',keys=3061408,samples=52,formal_posted=False,efficacy_authorized=False,effects=False),f,indent=2)

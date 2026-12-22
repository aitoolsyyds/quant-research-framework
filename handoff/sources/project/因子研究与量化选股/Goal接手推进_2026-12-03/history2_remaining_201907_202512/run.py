"""Serial original phases under the existing live resource supervisor."""
from pathlib import Path
import json,sys,time,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity

def verify():
 for name,digest in json.loads((HERE/'SOURCE_PINS.json').read_bytes()).items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'SOURCE_DRIFT'
def main():
 verify();plan=json.loads((HERE/'PLAN.json').read_bytes());wait=plan['wait_for']
 while True:
  actual=process_identity(wait['pid'])
  if actual is None:break
  assert actual==tuple(wait['identity']),'WAIT_OWNER_PID_REUSED';time.sleep(10)
 terminal=json.loads(Path(wait['terminal']).read_bytes());assert terminal['status']=='ISOLATED_4MONTH_RECOVERY_NATIVE_PASSED_NOT_POSTED'
 verify();source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_remaining_history2_existing_supervisor',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
 results=[]
 for wave in plan['waves']:
  for phase in ['prepare','expected','compute','check']:verify();s.phase(wave['tag'],phase)
  r=json.loads((HERE/'runs'/wave['tag']/'calculation/COMPARISON_READY.json').read_bytes());assert r['status']=='CHECKED' and not r['differences'] and set(r['report'])==set(wave['months'])
  results.append(dict(tag=wave['tag'],keys=sum(x['rows'] for x in r['report'].values()),samples=sum(x['samples'] for x in r['report'].values())))
  (HERE/'PROGRESS.json').write_text(json.dumps(results,indent=2))
 assert sum(x['keys'] for x in results)==plan['keys']
 (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='REMAINING_HISTORY2_NATIVE_PHASES_PASSED_NOT_FORMAL_ACCEPTANCE',results=results,effects=False),indent=2))
if __name__=='__main__':main()

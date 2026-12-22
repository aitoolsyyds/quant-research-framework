"""Reuse the existing bounded supervisor after exact bucket15 lane owner exits."""
from pathlib import Path
import json,sys,hashlib,time,importlib.util
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity
original=HERE.parent/'fiscal_partial_recovery/supervise.py'
release=json.loads((HERE/'REVIEW_RELEASE.json').read_bytes())
assert hashlib.sha256(original.read_bytes()).hexdigest()==release['supervisor_sha256'],'SUPERVISOR_SOURCE_DRIFT_BEFORE_IMPORT'
spec=importlib.util.spec_from_file_location('_history2_existing_resource_supervisor',original);supervisor=importlib.util.module_from_spec(spec);spec.loader.exec_module(supervisor);supervisor.HERE=HERE

def main():
 wait=json.loads((HERE/'WAIT_FOR_MONTH15.json').read_bytes());review=json.loads((HERE/'REVIEW_RELEASE.json').read_bytes())
 assert review['recover_sha256']==hashlib.sha256((HERE/'recover.py').read_bytes()).hexdigest(),'REVIEWED_SOURCE_DRIFT'
 while True:
  actual=process_identity(wait['pid'])
  if actual is None:break
  assert actual==tuple(wait['identity']),'WAIT_OWNER_PID_REUSED';time.sleep(10)
 assert Path(wait['terminal']).is_file(),'PREDECESSOR_TERMINAL_REQUIRED'
 for name,digest in json.loads((HERE/'SOURCE_PINS.json').read_bytes()).items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'SOURCE_DRIFT'
 for kind in ['compute','check']:
  for name,digest in json.loads((HERE/'SOURCE_PINS.json').read_bytes()).items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'PHASE_SOURCE_OR_CONTROL_DRIFT'
  supervisor.phase('201903_201906',kind)
 result=json.loads((HERE/'calculation/COMPARISON_READY.json').read_bytes());assert result['status']=='CHECKED' and not result['differences'] and set(result['report'])=={'201903','201904','201905','201906'}
 (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='ISOLATED_4MONTH_RECOVERY_NATIVE_PASSED_NOT_POSTED',keys=sum(v['rows'] for v in result['report'].values()),samples=sum(v['samples'] for v in result['report'].values()),effects=False),indent=2))
if __name__=='__main__':main()

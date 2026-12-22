from pathlib import Path
import json,sys,time,os,hashlib,fcntl,importlib.util
HERE=Path(__file__).resolve().parent;BASE=HERE.parent
sys.path.insert(0,str(BASE.parent/'本地自动流水线_2026-12-03/scheduler_v2'))
from processes import process_identity
def verify(release):
 for ref in release['pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'CHECK_RELEASE_DRIFT'
def main():
 with (HERE/'follower.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  release=json.loads((HERE/'FOLLOW_RELEASE.json').read_text());verify(release);owner=release['wait_for']
  while True:
   actual=process_identity(owner['pid'])
   if actual is None:break
   assert actual==tuple(owner['identity']),'WAIT_OWNER_PID_REUSED'
   time.sleep(10)
  verify(release);prod=BASE/'technical44_native_run_v1'
  terminal=json.loads((prod/'COMPUTE_TERMINAL.json').read_text());assert terminal['natives']==43 and terminal['status']=='43_NATIVE_COMPUTATIONS_COMPLETE_NOT_INDEPENDENTLY_ACCEPTED'
  progress=json.loads((prod/'PROGRESS.json').read_text());assert len({r['native'] for r in progress if r['complete']})==43
  spec=importlib.util.spec_from_file_location('_original_bounded_technical_check',BASE/'fiscal_partial_recovery/supervise.py');s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  s.phase('technical44.full_structure_original56','check')
  result=json.loads((HERE/'RESULT.json').read_text());assert result['status']=='FULL44_ORIGINAL_STRUCTURE_AND56_SAMPLES_PASSED'
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='FULL44_NATIVE_CHECK_PASSED_AWAITING_ROOT_ACCEPTANCE',result=str(HERE/'RESULT.json'),efficacy_authorized=False,effects=False),f,indent=2)
if __name__=='__main__':main()

"""Observe an existing orphan honestly, then directly wait on original checker."""
from pathlib import Path
import sys,json,time,os,signal,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;REC=HERE.parent/'fiscal_partial_recovery';PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03';TASK='fiscal162.201208.201209'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity,group_rss

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 phase=REC/'native'/TASK;launch=json.loads((phase/'compute.launch.json').read_bytes());pid=launch['pid'];reason=None;peak=0
 for name,digest in json.loads((REC/'CODE_PINS.json').read_bytes()).items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest
 while True:
  actual=process_identity(pid)
  if actual is None:break
  assert actual==tuple(launch['identity']),'PID_REUSED'
  peak=max(peak,group_rss().get(pid,0))
  if peak>launch['rss_cap'] or time.time()-(phase/'compute.launch.json').stat().st_mtime>7200 or (phase/'compute.log').stat().st_size>16*2**20:
   reason='ORIGINAL_RESOURCE_OR_TIME_LIMIT';os.killpg(pid,signal.SIGTERM)
   for _ in range(20):
    if process_identity(pid) is None:break
    time.sleep(.5)
   if process_identity(pid)==tuple(launch['identity']):os.killpg(pid,signal.SIGKILL)
   break
  time.sleep(2)
 assert process_identity(pid) is None,'ORPHAN_GROUP_NOT_SETTLED'
 out=REC/'runs'/('recovery.'+TASK);produced=out/'RECOVERY_PRODUCED.json'
 observation=dict(pid=pid,identity=launch['identity'],native_exit=None,source='ORPHAN_DISAPPEARANCE_OBSERVED_NO_WAIT',reason=reason,peak_sampled_rss=peak,produced=pin(produced) if produced.exists() else None)
 (HERE/'ORPHAN_OBSERVATION.json').write_text(json.dumps(observation,indent=2));assert reason is None and produced.is_file(),'NO_NORMAL_PRODUCTION_MARKER'
 made=json.loads(produced.read_bytes());assert made['pid']==pid and made['task']==TASK
 ref=made['result'];assert pin(Path(ref['path']))==ref
 for name,digest in json.loads((REC/'CODE_PINS.json').read_bytes()).items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest
 spec=importlib.util.spec_from_file_location('_existing_partial_supervisor',REC/'supervise.py');s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);assert not (phase/'check.log').exists();s.phase(TASK,'check')
 checked=out/'RECOVERY_INDEPENDENT_CHECK.json';proof=json.loads(checked.read_bytes());assert proof['status']=='MIXED_INDEPENDENT_CHECK_PASSED_NOT_FORMALLY_POSTED'
 (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='COMPUTE_EXIT_UNOBSERVED_ORIGINAL_INDEPENDENT_CHECK_PASSED_NOT_POSTED',compute_exit=None,check=pin(checked),keys=sum(x['keys'] for x in proof['reports']),samples=sum(x['independent_cases'] for x in proof['reports']),effects=False),indent=2))
if __name__=='__main__':main()

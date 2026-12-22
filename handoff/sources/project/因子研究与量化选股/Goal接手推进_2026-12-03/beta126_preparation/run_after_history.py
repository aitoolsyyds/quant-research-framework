"""Resume the unchanged native Beta scheduler after the current production lane."""
from pathlib import Path
import json,sys,time,hashlib,subprocess,os,shutil
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity

def verify():
 ready=json.loads((HERE/'READY.json').read_bytes())
 for ref in [ready['config'],ready['policy'],*ready['sources']]:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'BETA_CONTROL_DRIFT'
 return ready

def main():
 ready=verify();wait=json.loads((HERE/'WAIT_FOR.json').read_bytes())
 while True:
  actual=process_identity(wait['pid'])
  if actual is None:break
  assert actual==tuple(wait['identity']),'WAIT_OWNER_PID_REUSED';time.sleep(10)
 final=json.loads(Path(wait['terminal']).read_bytes());assert final['status']=='REMAINING_HISTORY2_NATIVE_PHASES_PASSED_NOT_FORMAL_ACCEPTANCE'
 verify();assert shutil.disk_usage(HERE).free>=8*2**30
 from contracts import load_plan
 state,resources,nodes,_=load_plan(HERE/'config.json',HERE/'policy.json');assert len(nodes)==126
 command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(PIPE/'scheduler_v2/pipeline.py'),'--config',str(HERE/'config.json'),'--policy',str(HERE/'policy.json'),'resume']
 with (HERE/'native_scheduler.log').open('x') as log:
  child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
  (HERE/'NATIVE_LAUNCH.json').write_text(json.dumps(dict(pid=child.pid,identity=process_identity(child.pid),argv=command,state_dir=str(state),effects=False),ensure_ascii=False,indent=2))
  code=child.wait()
 (HERE/'NATIVE_EXIT.json').write_text(json.dumps(dict(pid=child.pid,native_exit=code,source='OWN_SUBPROCESS_WAIT',formal_acceptance=False,effects=False),indent=2));assert code==0,'BETA_SCHEDULER_NOT_SUCCESS'
if __name__=='__main__':main()

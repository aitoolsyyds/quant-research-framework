"""Wait for technical production lane; bound two original partial recovery scopes."""
from pathlib import Path
import json,sys,time,os,signal,subprocess,hashlib,fcntl
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity,group_rss

def phase(task,kind):
 out=HERE/'native'/task;out.mkdir(parents=True,exist_ok=True)
 cap=(3 if kind=='compute' else 2)*(1<<30)
 command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]
 with (out/(kind+'.log')).open('x') as log:
  child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
  start=time.monotonic();identity=process_identity(child.pid);reason=None;peak=0
  (out/(kind+'.launch.json')).write_text(json.dumps(dict(pid=child.pid,identity=identity,argv=command,rss_cap=cap,effects=False),ensure_ascii=False,indent=2))
  try:
   while child.poll() is None:
    rss=group_rss().get(child.pid,0);peak=max(peak,rss)
    if rss>cap or time.monotonic()-start>7200 or log.tell()>16*(1<<20):
     reason='RESOURCE_OR_TIME_LIMIT';os.killpg(child.pid,signal.SIGTERM);break
    time.sleep(.5)
   try:code=child.wait(timeout=10)
   except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGKILL);code=child.wait()
  except BaseException:
   if child.poll() is None:os.killpg(child.pid,signal.SIGTERM);child.wait()
   raise
 (out/(kind+'.exit.json')).write_text(json.dumps(dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',reason=reason,peak_sampled_rss=peak,seconds=time.monotonic()-start,effects=False),ensure_ascii=False,indent=2))
 assert code==0 and reason is None,(task,kind,'native phase failed')

def main():
 wait=json.loads((HERE/'WAIT_FOR.json').read_bytes());pins=json.loads((HERE/'CODE_PINS.json').read_bytes())
 with (HERE/'supervisor.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  (HERE/'WAITING.json').write_text(json.dumps(dict(pid=os.getpid(),identity=process_identity(os.getpid()),wait_for=wait,effects=False),ensure_ascii=False,indent=2))
  while True:
   actual=process_identity(wait['pid'])
   if actual is None:break
   assert actual==tuple(wait['identity']),'wait owner PID reused';time.sleep(10)
  tech=HERE.parent/'tech265_51block_continuation_v2';assert (tech/'TERMINAL.json').is_file()
  for f in tech.glob('*.exit.json'):
   r=json.loads(f.read_bytes());assert process_identity(r['supervisor_pid'])!=(r['supervisor_pgid'],r['supervisor_start_identity']),'technical group still live'
  for name,digest in pins.items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'recovery code drift'
  for task in ['fiscal162.201204.201205','fiscal162.201208.201209']:
   phase(task,'compute');phase(task,'check')
  (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='TWO_PARTIAL_SCOPES_NATIVE_COMPUTE_CHECK_PASSED_NOT_POSTED',effects=False)))

if __name__=='__main__':main()

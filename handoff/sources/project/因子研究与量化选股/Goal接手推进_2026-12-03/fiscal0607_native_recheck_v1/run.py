from pathlib import Path
import json,sys,time,os,signal,subprocess,hashlib,fcntl
HERE=Path(__file__).resolve().parent
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/本地自动流水线_2026-12-03/scheduler_v2')
from processes import process_identity,group_rss
def phase(task,kind):
 out=HERE/'native'/task;out.mkdir(parents=True,exist_ok=True)
 cap=(3 if kind=='compute' else 2)*(1<<30)
 command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'check.py')]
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
for name,digest in json.loads((HERE/'PINS.json').read_text()).items():
 assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'SOURCE_DRIFT'
phase('fiscal162.201206.201207','check')

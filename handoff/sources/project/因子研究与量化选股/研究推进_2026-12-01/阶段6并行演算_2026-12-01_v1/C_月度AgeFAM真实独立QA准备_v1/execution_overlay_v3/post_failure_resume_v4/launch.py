import json,os,subprocess,sys,time
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'execution.json').exists()or(P/'run1').exists():raise FileExistsError('no replay')
t=time.monotonic();cmd=[sys.executable,'-u','-B',str(P/'resume.py')];proc=subprocess.Popen(cmd,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
r={'launcher_PID':os.getpid(),'PID':proc.pid,'command':cmd,'started_utc':datetime.now(timezone.utc).isoformat(),'exit':None};(P/'execution.json').write_text(json.dumps(r,indent=2)+'\n');print(json.dumps(r),flush=True)
with(P/'run.log').open('a')as f:
    for line in proc.stdout:f.write(line);f.flush();print(line,end='',flush=True)
code=proc.wait();r.update(exit=code,elapsed_seconds=time.monotonic()-t,ended_utc=datetime.now(timezone.utc).isoformat());(P/'execution.json').write_text(json.dumps(r,indent=2)+'\n');print(json.dumps(r),flush=True);raise SystemExit(code)

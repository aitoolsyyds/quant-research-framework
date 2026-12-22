"""One native execution, visible flushed stdout and retained PID/exit/log."""
import json,os,subprocess,sys,time
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'execution.json').exists()or(P/'run1').exists():raise FileExistsError('no automatic replay')
cmd=[sys.executable,'-u','-B',str(P/'run_qa.py')]
start=time.monotonic();proc=subprocess.Popen(cmd,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
receipt={'launcher_PID':os.getpid(),'PID':proc.pid,'command':cmd,'started_utc':datetime.now(timezone.utc).isoformat(),'exit':None}
(P/'execution.json').write_text(json.dumps(receipt,indent=2)+'\n');print(json.dumps(receipt),flush=True)
with(P/'run.log').open('a')as log:
    for line in proc.stdout:log.write(line);log.flush();print(line,end='',flush=True)
code=proc.wait();receipt.update(exit=code,elapsed_seconds=time.monotonic()-start,ended_utc=datetime.now(timezone.utc).isoformat());(P/'execution.json').write_text(json.dumps(receipt,indent=2)+'\n');print(json.dumps(receipt),flush=True)
raise SystemExit(code)

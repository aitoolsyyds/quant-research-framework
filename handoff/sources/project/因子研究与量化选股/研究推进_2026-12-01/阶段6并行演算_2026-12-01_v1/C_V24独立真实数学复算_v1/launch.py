"""Visible native process and append-only stdout log; never automatic replay."""
import json,os,subprocess,sys,time
from datetime import datetime,timezone
from pathlib import Path
P=Path(__file__).resolve().parent
if (P/'execution.json').exists() or (P/'run1').exists():
    raise FileExistsError('Do not replay an existing execution.')
command=[sys.executable,'-u','-B',str(P/'run.py')]
start=time.monotonic()
proc=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
receipt={'launcher_PID':os.getpid(),'PID':proc.pid,'command':command,'started_utc':datetime.now(timezone.utc).isoformat(),'actual_exit':None}
(P/'execution.json').write_text(json.dumps(receipt,indent=2)+'\n')
print(json.dumps(receipt),flush=True)
with (P/'run.log').open('a') as log:
    for line in proc.stdout:
        log.write(line);log.flush();print(line,end='',flush=True)
code=proc.wait();receipt.update(actual_exit=code,elapsed_seconds=time.monotonic()-start,ended_utc=datetime.now(timezone.utc).isoformat())
(P/'execution.json').write_text(json.dumps(receipt,indent=2)+'\n')
print(json.dumps(receipt),flush=True)
raise SystemExit(code)

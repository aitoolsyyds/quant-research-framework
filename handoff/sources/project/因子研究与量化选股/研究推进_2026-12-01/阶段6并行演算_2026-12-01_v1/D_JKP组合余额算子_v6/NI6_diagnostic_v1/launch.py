import json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'launch_execution.json').exists():raise FileExistsError('no blind retry')
command=[sys.executable,'-B',str(P/'project_once.py')]
with(P/'run.log').open('w')as log:
 child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT);r={'status':'RUNNING','PID':child.pid,'command':command,'start_utc':datetime.now(timezone.utc).isoformat()};(P/'launch_execution.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True);code=child.wait();r.update(exit=code,status='EXIT0'if code==0 else'FAILED_RETAINED',end_utc=datetime.now(timezone.utc).isoformat());(P/'launch_execution.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True);sys.exit(code)

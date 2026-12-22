import json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'execution.json').exists():raise FileExistsError('preserve originalrun; no automaticreplay')
c=json.loads((P/'run_contract.json').read_text());command=[sys.executable,'-B',str(P/'run.py'),'--run-id',c['run_id']]
with(P/'run.log').open('x')as log:
 proc=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT);r={'command':command,'PID':proc.pid,'status':'RUNNING','start_utc':datetime.now(timezone.utc).isoformat()};(P/'execution.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True);rc=proc.wait();r.update(exit=rc,status='EXIT_0'if rc==0 else'FAILED_RETAINED',end_utc=datetime.now(timezone.utc).isoformat());(P/'execution.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True)
raise SystemExit(rc)

import sys,json,subprocess,hashlib
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'live_run.json').exists():raise FileExistsError('preserveexistingattempt; donotautomaticallyreplaysource')
cmd=[sys.executable,'-B',str(P/'worker.py')]
with(P/'run.log').open('x')as log:
 p=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT);r={'status':'RUNNING_ONCE_SHARED33','PID':p.pid,'command':cmd,'start_utc':datetime.now(timezone.utc).isoformat(),'worker_sha256':hashlib.sha256((P/'worker.py').read_bytes()).hexdigest(),'log':str(P/'run.log')};(P/'live_run.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True);rc=p.wait();r.update(status='EXIT_0_PENDING_CONTROLLER_CACHE_ACCEPTANCE'if rc==0 else'FAILED_RETAINED_NO_SOURCE_REPLAY',exit=rc,end_utc=datetime.now(timezone.utc).isoformat());(P/'live_run.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'PID':p.pid,'exit':rc,'status':r['status']}),flush=True);raise SystemExit(rc)

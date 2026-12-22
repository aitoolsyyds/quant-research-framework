import sys,json,subprocess,hashlib
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent;cmd=[sys.executable,'-B',str(P/'worker.py')]
if(P/'live_run.json').exists():raise FileExistsError('existing attempt; never automatically replay')
with(P/'run.log').open('x')as log:
 p=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT,cwd=Path.cwd())
 r={'status':'RUNNING','PID':p.pid,'command':cmd,'log':str(P/'run.log'),'start_utc':datetime.now(timezone.utc).isoformat(),'code_sha256':hashlib.sha256((P/'worker.py').read_bytes()).hexdigest()}
 (P/'live_run.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True)
 rc=p.wait();r.update(status='RAW_VALUES_COMPLETE_PENDING_ORACLE'if rc==0 else'FAILED_RETAINED',exit=rc,end_utc=datetime.now(timezone.utc).isoformat());(P/'live_run.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'PID':p.pid,'exit':rc,'status':r['status']}),flush=True)
 raise SystemExit(rc)

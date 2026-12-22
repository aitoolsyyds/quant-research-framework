import json,sys,subprocess
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'cache36_execution.json').exists():raise FileExistsError('preserve existing run; no automatic replay')
records=[]
for script in ['calculate_cache36.py','independent_cache36.py']:
 cmd=[sys.executable,'-B',str(P/script)];start=datetime.now(timezone.utc).isoformat()
 with(P/(script+'.log')).open('x')as log:
  p=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT);r={'script':script,'command':cmd,'PID':p.pid,'status':'RUNNING','start_utc':start};records.append(r);(P/'cache36_execution.json').write_text(json.dumps(records,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True);rc=p.wait();r.update(status='EXIT_0'if rc==0 else'FAILED_RETAINED',exit=rc,end_utc=datetime.now(timezone.utc).isoformat());(P/'cache36_execution.json').write_text(json.dumps(records,ensure_ascii=False,indent=2)+'\n')
 if rc:raise SystemExit(rc)
print('CACHE36_AND_INDEPENDENT_PASS',flush=True)

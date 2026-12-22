import json,sys,subprocess
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'execution_manualfix.json').exists():raise FileExistsError('preserve realrun; no automatic replay')
records=[]
for script in ['run_formulas.py','independent_oracle.py']:
 command=[sys.executable,'-B',str(P/script)]
 with(P/(script+'.manualfix.log')).open('x')as log:
  proc=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT);r={'command':command,'PID':proc.pid,'status':'RUNNING','start_utc':datetime.now(timezone.utc).isoformat()};records.append(r);(P/'execution_manualfix.json').write_text(json.dumps(records,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False),flush=True);rc=proc.wait();r.update(exit=rc,status='EXIT_0'if rc==0 else'FAILED_RETAINED',end_utc=datetime.now(timezone.utc).isoformat());(P/'execution_manualfix.json').write_text(json.dumps(records,ensure_ascii=False,indent=2)+'\n')
 if rc:raise SystemExit(rc)
print('PRODUCER_AND_INDEPENDENT_EXIT0',flush=True)

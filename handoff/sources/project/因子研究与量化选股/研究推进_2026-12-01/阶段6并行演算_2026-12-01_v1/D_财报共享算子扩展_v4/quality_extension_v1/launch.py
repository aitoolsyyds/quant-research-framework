import subprocess,sys,json
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
if(P/'launch_execution.json').exists():raise FileExistsError('no blind replay')
a=P.parents[4]/'中控/新中控接手_2026-12-01/财报108行38字段质量一次投影中控授权_v1.json'
# Actual board root is explicit, rather than inferred from a moving stage depth.
a=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/财报108行38字段质量一次投影中控授权_v1.json')
command=[sys.executable,'-B',str(P/'read_quality_authorized.py'),'--authorization',str(a)]
with(P/'run.log').open('w')as log:
 child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT)
 receipt={'command':command,'PID':child.pid,'status':'RUNNING','start_utc':datetime.now(timezone.utc).isoformat()};(P/'launch_execution.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n');print(json.dumps(receipt,ensure_ascii=False),flush=True)
 code=child.wait();receipt.update(exit=code,status='EXIT_0'if code==0 else'FAILED_RETAINED',end_utc=datetime.now(timezone.utc).isoformat());(P/'launch_execution.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n');print(json.dumps(receipt,ensure_ascii=False),flush=True);sys.exit(code)

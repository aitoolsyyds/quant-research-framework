from pathlib import Path
import subprocess,sys,json,os,time
from datetime import datetime,timezone
HERE=Path(__file__).resolve().parent
V4=HERE.parents[1]
PROJECT=V4.parents[4]
receipt=PROJECT/'因子研究与量化选股/中控/新中控接手_2026-12-01/Beta全参考域C独立答案V4真实计算中控授权_v1.json'
command=[str(PROJECT/'.venv-qlib/bin/python'),'-B',str(V4/'run_independent.py'),'--receipt',str(receipt),'--receipt-sha256','3cc019051101e2c12eb0e24260c470d4a5bd03d036c0c328a7b3c06567447e8f','--run-id','beta_independent_full16969_v4_run1']
if (HERE/'started.json').exists():raise SystemExit('ALREADY_STARTED_NO_REPLAY')
start=time.monotonic()
with (HERE/'run.log').open('x')as log:
 env=os.environ.copy();env['PYTHONUNBUFFERED']='1'
 p=subprocess.Popen(command,cwd=PROJECT,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
 record=dict(command=command,PID=p.pid,wrapper_PID=os.getpid(),started_UTC=datetime.now(timezone.utc).isoformat(),run_id='beta_independent_full16969_v4_run1')
 (HERE/'started.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
 print('ACTUAL_CHILD_PID',p.pid,flush=True)
 for line in p.stdout:log.write(line);log.flush();sys.stdout.write(line);sys.stdout.flush()
 code=p.wait()
 record.update(exit_code=code,elapsed_seconds=time.monotonic()-start,ended_UTC=datetime.now(timezone.utc).isoformat())
 (HERE/'exit.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
 print('ACTUAL_CHILD_EXIT',code,flush=True)
 raise SystemExit(code)

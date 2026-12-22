from pathlib import Path
import subprocess,sys,json,os,time,resource
from datetime import datetime,timezone
HERE=Path(__file__).resolve().parent;COMP=HERE.parents[1];PROJECT=COMP.parents[3]
receipt=PROJECT/'因子研究与量化选股/中控/新中控接手_2026-12-01/Beta完整对照实际运行中控授权_v1.json'
command=[str(PROJECT/'.venv-qlib/bin/python'),'-B',str(COMP/'run_compare.py'),'--receipt',str(receipt),'--receipt-sha256','52a865b0e67bc842f44cbed16221d865ae9c174d1fdabd6c3c9f602b0d05cb86','--run-id','beta_full_compare_v1_run1']
if(HERE/'started.json').exists():raise SystemExit('ALREADY_STARTED_NO_REPLAY')
t=time.monotonic()
with(HERE/'run.log').open('x')as f:
 env=os.environ.copy();env['PYTHONUNBUFFERED']='1';p=subprocess.Popen(command,cwd=PROJECT,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
 d=dict(command=command,PID=p.pid,wrapper_PID=os.getpid(),start_UTC=datetime.now(timezone.utc).isoformat());(HERE/'started.json').write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n');print('NATIVE_COMPARE_PID',p.pid,flush=True)
 for line in p.stdout:f.write(line);f.flush();sys.stdout.write(line);sys.stdout.flush()
 code=p.wait();usage=resource.getrusage(resource.RUSAGE_CHILDREN);d.update(exit_code=code,seconds=time.monotonic()-t,end_UTC=datetime.now(timezone.utc).isoformat(),children_RSS_highwater_bytes=usage.ru_maxrss,children_user_CPU_seconds=usage.ru_utime,children_system_CPU_seconds=usage.ru_stime,resource_scope='WrapperlaunchedoneknownnativeCLIchild; childrenhighwaternotconcurrenttreeRSS')
 (HERE/'exit.json').write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n');print('NATIVE_COMPARE_EXIT',code,flush=True);raise SystemExit(code)

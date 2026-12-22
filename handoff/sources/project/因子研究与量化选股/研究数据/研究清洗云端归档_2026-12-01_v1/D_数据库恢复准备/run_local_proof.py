"""Recorded one-shot local namespace proof. Never uploads or reruns an attempt."""
import sys,subprocess,json,hashlib,os
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
ROOT=P.parents[3];site=ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/environment/.venv/lib/python3.12/site-packages'
name=sys.argv[1]if len(sys.argv)>1 else'local_restore_attempt5';out=P/name
resume_probes='--probes-only'in sys.argv
if out.exists()and not resume_probes:raise FileExistsError(out)
commands=[[sys.executable,'-B',str(P/'restore.py'),'--a-manifest',str(P.parent/'A_有效数据归档/closure_manifest_v2.json'),'--output',str(out),'--local-proof','--duckdb-site',str(site)],*[ [sys.executable,'-B',str(P/f),str(out)]for f in ['probe_database.py','probe_current.py']]]
if resume_probes:commands=commands[1:]
results=[]
for i,cmd in enumerate(commands):
 log=P/(name+'_command_'+str(i)+'.log');start=datetime.now(timezone.utc).isoformat()
 with log.open('w')as f:
  process=subprocess.Popen(cmd,stdout=f,stderr=subprocess.STDOUT,cwd=ROOT);pid=process.pid;rc=process.wait()
 results.append({'command':cmd,'cwd':str(ROOT),'pid':pid,'exit':rc,'start_utc':start,'end_utc':datetime.now(timezone.utc).isoformat(),'log':str(log)})
 (P/(name+'_execution.json')).write_text(json.dumps({'status':'PASS_LOCAL_NAMESPACE'if i==len(commands)-1 and rc==0 else'RUNNING'if rc==0 else'FAILED_RETAINED','commands':results},ensure_ascii=False,indent=2)+'\n')
 if rc:raise SystemExit(rc)
print('PASS_LOCAL_NAMESPACE',name)

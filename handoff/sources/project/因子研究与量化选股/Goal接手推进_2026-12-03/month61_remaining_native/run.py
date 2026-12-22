"""Serial original annual native phases; first bucket15 real check is the smoke prerequisite."""
from pathlib import Path
import json,sys,time,signal,fcntl,hashlib,importlib.util,os
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
spec=importlib.util.spec_from_file_location('_existing_month_native_supervisor',PIPE/'tech265_capacity_native_run_v1/run_once.py');s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s)
for signum in (signal.SIGINT,signal.SIGHUP,signal.SIGTERM):signal.signal(signum,s.stop)
s.ATTEMPT=1

def checked(ref):
 actual=ref
 if ref['path']=='/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python':
  real=Path(ref['path']).resolve();s.require(str(real)=='/Library/Frameworks/Python.framework/Versions/3.12/bin/python3.12','REGISTERED_PYTHON_TARGET_DRIFT');actual=ref|{'path':str(real)}
 s.pinned(actual)
def main():
 first=HERE.parent/'month61_bucket15_native/month61.15.2010.native_run_v2/TERMINAL.json'
 while not first.exists():time.sleep(10)
 s.require(json.loads(first.read_bytes())['status']=='NATIVE_COMPUTE_AND_CHECK_PASSED','FIRST_REAL_ANNUAL_FAILED')
 manifest=json.loads((HERE/'PLANS_READY.json').read_bytes());results=[]
 for job in manifest['jobs']:
  checked(job['plan']);node=json.loads(Path(job['plan']['path']).read_bytes());s.ID=job['scope'];s.HERE=HERE/(s.ID+'.native_run');s.HERE.mkdir();record=dict(scope=s.ID,runner_pid=os.getpid(),effects=False,sqlite_written=False)
  try:
   for phase in ['compute','check']:
    for ref in node['task']['inputs']+node['code_pins']:checked(ref)
    with (s.HERE/(phase+'.lock')).open('xb') as lease:
     fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);receipt=s.phase(HERE/'native_state',node,phase,lease.fileno())
    if phase=='check':identity=s.checked_receipt(receipt,node)
   record.update(status='NATIVE_COMPUTE_AND_CHECK_PASSED',receipt=str(receipt),output_identity=identity)
  except Exception as error:record.update(status='NOT_PASSED_ISOLATED',error=repr(error))
  s.write_marker(s.HERE/'TERMINAL.json',record);results.append(record)
  (HERE/'PROGRESS.json').write_text(json.dumps(results,ensure_ascii=False,indent=2))
  if record['status']!='NATIVE_COMPUTE_AND_CHECK_PASSED':break
 s.write_marker(HERE/'TERMINAL.json',dict(results=results,passed=sum(r['status']=='NATIVE_COMPUTE_AND_CHECK_PASSED' for r in results),effects=False,sqlite_written=False))
if __name__=='__main__':main()

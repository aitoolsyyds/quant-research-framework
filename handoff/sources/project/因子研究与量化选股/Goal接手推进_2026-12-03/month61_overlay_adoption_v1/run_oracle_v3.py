"""Bounded execution of existing B101 independent-oracle phases for bucket15."""
from pathlib import Path
import json,sys,subprocess,time,os,signal,hashlib,fcntl,shutil
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity,group_rss
PYTHON='/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python'
def one(bucket):
 out=HERE/f'native_oracle_v3_{bucket:02d}';out.mkdir();pins={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in [HERE/'oracle_entry_v3.py',HERE/'numerical_v2'/f'bucket_{bucket:02d}'/'execution_scope.json',HERE/'numerical_v2'/f'bucket_{bucket:02d}'/'prespecified_scope.json']}
 (out/'PINS.json').write_text(json.dumps(pins,indent=2))
 with (out/'worker.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  if bucket==27:
   prior=HERE/'native_oracle_v2_27/input.exit.json';exit=json.loads(prior.read_bytes());receipt=HERE/'numerical_v2/bucket_27/verified_input_v1/input_receipt.json';record=json.loads(receipt.read_bytes())
   assert exit['native_exit']==0 and exit['reason'] is None and exit['pid']==record['pid'] and record['status']=='PASS_INPUT_ONLY'
   (out/'INHERITED_INPUT.json').write_text(json.dumps(dict(original_exit=str(prior),original_receipt=str(receipt),receipt_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),input_repeated=False),indent=2))
  for phase in (['expected','readback'] if bucket==27 else ['input','expected','readback']):
   for name,h in pins.items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==h,'ENTRY_OR_SCOPE_DRIFT'
   assert shutil.disk_usage(HERE).free>=8*2**30
   command=[PYTHON,'-B','-u',str(HERE/'oracle_entry_v3.py'),str(bucket),phase]
   with (out/(phase+'.log')).open('x') as log:
    child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,start_new_session=True);start=time.monotonic();identity=process_identity(child.pid);peak=0;reason=None
    (out/(phase+'.launch.json')).write_text(json.dumps(dict(pid=child.pid,identity=identity,argv=command,rss_cap=2**30)))
    while child.poll() is None:
     peak=max(peak,group_rss().get(child.pid,0))
     if peak>2**30 or time.monotonic()-start>7200 or (out/(phase+'.log')).stat().st_size>16*2**20:
      reason='RESOURCE_OR_TIME_LIMIT';os.killpg(child.pid,signal.SIGTERM);break
     time.sleep(.5)
    try:code=child.wait(timeout=10)
    except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGKILL);code=child.wait()
   record=dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',reason=reason,peak_sampled_rss=peak,seconds=time.monotonic()-start)
   (out/(phase+'.exit.json')).write_text(json.dumps(record,indent=2));assert code==0 and reason is None,(phase,record)
  assert (HERE/'numerical_v2'/f'bucket_{bucket:02d}'/'EXPECTED_READY.json').is_file()
  (out/'TERMINAL.json').write_text(json.dumps(dict(status='EXACT_MIXED_THREE_ORACLE_PHASES_NATIVE_PASSED_NOT_PRODUCTION',effects=False)))
if __name__=='__main__':
 for bucket in [27,30]:one(bucket)

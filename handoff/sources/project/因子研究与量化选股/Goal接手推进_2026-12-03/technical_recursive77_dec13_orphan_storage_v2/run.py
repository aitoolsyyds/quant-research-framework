from pathlib import Path
from types import FunctionType
import sys,fcntl,os,json
import recover as R
B=R.B;H=R.H;G=R.G
sys.path.insert(0,str(B.H));M=B.load(B.H/'run.py','_orphan_original_phase');T=B.load(B.H/'time_budget.py','_orphan_original_cumulative')
def remaining(scope,p,kind):
 base=FunctionType(T.remaining.__code__,T.remaining.__globals__|dict(api=B),T.remaining.__name__)(scope,p,kind);used=0
 for f in (H/'scopes/block_240').rglob('*.time_charge.json'):
  c=B.doc(f)
  if c['lane']==base['lane']:used+=c['seconds']
 used+=B.doc(H/'V1_PRIOR_CHARGE.json')['storage_seconds_conservative'];base['already_used_seconds']+=used;base['remaining_seconds']-=used;assert base['remaining_seconds']>0;return base
A=R.A;A.H=H
private=FunctionType(M.phase.__code__,M.phase.__globals__|dict(H=H,api=A,time_budget=type('Time',(),dict(remaining=staticmethod(remaining),number=staticmethod(T.number)))()),M.phase.__name__)
def main():
 scope=H/'scopes/block_240';full,_=B.scope(R.OLD,False);p,_=B.view(R.OLD/'days'/R.DAY,False)
 with(H/'exclusive.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  B.save(H/'STARTED.json',dict(pid=os.getpid(),identity=M.process_identity(os.getpid()),release=B.pin(H/'RELEASE.json'),compute_called=False))
  try:
   assert B.doc(H/'V1_COLD_ADOPTION.json')['status']=='ROOT_ACCEPTED_V1_COLD_DESPITE_INCORRECT_TIMEOUT_BINDING';private(scope,full,'merge');r=B.doc(scope/'BLOCK_STORAGE_RESULT.json');assert r['keys']==428 and r['full_block_capacity']['full_block_keys']==1264
   B.save(H/'TERMINAL.json',dict(status='ORPHAN_COLD107_AND_ORIGINAL_FULL_BLOCK_MERGE_QA0_WAIT_ROOT',result=B.pin(scope/'BLOCK_STORAGE_RESULT.json'),failed_raw_preserved=True,formal_credit=0))
  except BaseException as e:B.save(H/'FAILED.json',dict(error=repr(e),no_auto_retry=True));raise
if __name__=='__main__':main()

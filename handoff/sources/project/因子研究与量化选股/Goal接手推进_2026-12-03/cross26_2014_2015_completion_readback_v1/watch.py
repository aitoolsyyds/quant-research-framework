"""Bounded exact-owner metadata follower; never computes or calls a collector again."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,sys,json,time,os,hashlib
H=Path(__file__).resolve().parent;G=H.parent;P=G/'cross26_2014_2015_parallel_execution_v1';OLD=G/'cross26_2013_2023_execution_bridge_v1';sys.path.insert(0,str(OLD))
s=importlib.util.spec_from_file_location('_exact_existing_parallel_owner',P/'run.py');M=importlib.util.module_from_spec(s);s.loader.exec_module(M);B=M.B
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
def save(name,r):(H/name).write_text(json.dumps(r,indent=2))
def stable(path):
 deadline=time.monotonic()+1
 while True:
  try:return json.loads(path.read_text())
  except(FileNotFoundError,json.JSONDecodeError):
   assert time.monotonic()<deadline,'TERMINAL_METADATA_PERSISTENT_PARSE_FAILURE';time.sleep(.05)
def main():
 owners={y:stable(P/'years'/y/'STARTED.json')for y in ['2014','2015']};save('WATCH_STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),source_owner_pins={y:B.pin(P/'years'/y/'STARTED.json')for y in owners},kind='BOUNDED_METADATA_ONLY_NO_ORIGINAL_TASK_RESTART'));deadline=time.monotonic()+21600;done={}
 facade=SimpleNamespace(**vars(B));facade.H=P;full=FunctionType(M.R.full_result.__code__,M.R.full_result.__globals__|dict(H=P,B=facade),M.R.full_result.__name__)
 while len(done)<2:
  for y,r in owners.items():
   if y in done:continue
   identity=process_identity(r['pid']);assert identity is None or identity==tuple(r['identity']),'SOURCE_OWNER_PID_REUSED';owner=P/'years'/y
   if identity is not None:continue
   if not(owner/'TERMINAL.json').exists():
    time.sleep(1)
    if not(owner/'TERMINAL.json').exists():save(y+'_ORPHAN.json',dict(owner=r,failed=stable(owner/'FAILED.json')if(owner/'FAILED.json').exists()else None,status='OWNER_GONE_WITHOUT_TERMINAL_NOT_SUCCESS'));raise AssertionError('SOURCE_OWNER_GONE_NO_TERMINAL')
   actual=full(y);assert stable(owner/'TERMINAL.json')==stable(owner/'ACCEPTED_SCOPE.json')==actual
   q=B.doc(B.queue_ref(y));assert len(q['jobs'])==16
   for j in q['jobs']:assert(Path(j['directory'])/'COMPLETED.json').exists()
   done[y]=dict(result=actual,original_owner=r,source_terminal=B.pin(owner/'TERMINAL.json'),original_scope_acceptance=B.pin(owner/'ACCEPTED_SCOPE.json'),original_parent_exit_claimed=False,all16_completed_metadata=True,collector_recomputed=False,formal_credit=0);save(y+'_READBACK.json',done[y]);save('PROGRESS.json',dict(years=list(done),formal_credit=0))
  assert time.monotonic()<deadline,'BOUNDED6H_FOLLOWER_LIMIT';
  if len(done)<2:time.sleep(30)
 save('TERMINAL.json',dict(status='BOTH_ORIGINAL_YEARS_NATIVE_FULLCOLLECT_METADATA_CLOSED_WAIT_ROOT',records=done,keys=sum(x['result']['keys']for x in done.values()),formal_credit=0))
if __name__=='__main__':
 try:main()
 except BaseException as e:save('FAILED.json',dict(error=repr(e),no_restart=True));raise

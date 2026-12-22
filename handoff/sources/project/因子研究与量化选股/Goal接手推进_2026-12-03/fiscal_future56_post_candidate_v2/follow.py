"""Small-state observer for exact resumed scheduler; expensive verification only on new passed."""
from pathlib import Path
import json,time,os,sys,fcntl
import post as P
H=P.H

def save(path,value):
 with path.open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2)
def main():
 assert sys.argv[1:]in [['preflight'],['run']];b=P.binding();rows,owner=P.small_state(b)
 if sys.argv[1]=='preflight':
  print(json.dumps(dict(status='BOUND56_OBSERVER_FRONTDOOR_ONLY_NOT_PRIOR_OR_PAYLOAD_VERIFICATION',owner_identity=owner,selected56=len(b['selected56']),passed=sum(rows[k]['state']=='passed'for k in b['selected56']),official_write=False)));return
 auth=P.doc(H/'ROOT_EXECUTION_RELEASE.json');assert auth['release']==P.pin(H/'RELEASE.json')and auth['owner_binding']==P.pin(H/'OWNER_BINDING.json')
 with(H/'follower.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'STARTED.json',dict(pid=os.getpid(),identity=P.process_identity(os.getpid()),owner=b['identity'],binding=P.pin(H/'OWNER_BINDING.json'),release=P.pin(H/'RELEASE.json')));seen=set();started=time.monotonic();last_export=0
  while True:
   rows,owner=P.small_state(b);now=time.monotonic();passed={k for k in b['selected56']if rows[k]['state']=='passed'}
   if passed-seen and(now-last_export>=300 or owner is None):
    official=P.doc(P.T.v1.evidence.CTL/P.L.INDEX)['pairs'];selected=P.eligible(b,rows,official)
    if selected:
     try:result=P.export_for_controller(selected)
     except BaseException as e:
      save(H/'FAILED.json',dict(status='SOURCE_OR_TRANSACTION_FAILURE_PRESERVED_NO_RETRY',error=repr(e),selected=selected,compute_not_stopped=True));raise
     with(H/'EVENTS.jsonl').open('a')as f:f.write(json.dumps(result,ensure_ascii=False)+'\n')
    seen=passed;last_export=now
   if owner is None:
    save(H/'TERMINAL.json',dict(status='EXACT_OWNER_ENDED_NEW_PASSED_HANDLED_REMAINING_NOT_SUCCESS',passed=sorted(passed),remaining={k:rows[k]['state']for k in b['selected56']if rows[k]['state']!='passed'},formal_write_only_via_original_transaction=True));return
   assert now-started<7*86400,'BOUNDED7DAY_OBSERVER_NO_AUTO_RESTART';time.sleep(30)
if __name__=='__main__':main()

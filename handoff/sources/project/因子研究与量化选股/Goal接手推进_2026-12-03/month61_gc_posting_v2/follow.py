"""Only newly verified, not-posted scopes; no rereading old production every cycle."""
from pathlib import Path
import json,time,fcntl,sys
import post
H=Path(__file__).resolve().parent;sys.path.insert(0,str(post.G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
with(H/'follow.lock').open('a')as lease:
 fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);owner=post.doc(post.E/'ROOT_DISPATCH.json')
 while True:
  current=process_identity(owner['pid']);post.need(current is None or current==tuple(owner['identity']),'OWNER_PID_REUSED')
  try:
   records=post.records()
   if records:
    result=post.v.publish(post.v.shared.CTL,records)
    with(H/'EVENTS.jsonl').open('a')as f:f.write(json.dumps(result,ensure_ascii=False)+'\n')
  except BaseException as error:
   with(H/'TERMINAL_FAILED.json').open('x')as f:json.dump(dict(status='FOLLOWER_FAILED_PRESERVE_UNCOLLECTED_NOT_COMPLETE',error_type=type(error).__name__,error=str(error),compute_not_stopped=True),f,ensure_ascii=False,indent=2)
   raise
  if current is None:
   with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='AVAILABLE_VERIFIED_SCOPES_COLLECTED_NOT_FULL_COMPLETION',controller_adopted=(H/'ROOT_VALIDATOR_ADOPTION.json').exists(),effects=False),f,ensure_ascii=False,indent=2)
   break
  time.sleep(30)

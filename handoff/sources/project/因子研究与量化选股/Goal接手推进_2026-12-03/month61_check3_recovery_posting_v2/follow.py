"""300s deterministic publication; root-adopted mixed recovery and original new GC terminals."""
from pathlib import Path
import fcntl,json,os,sys,time
import monthly_check3_post as p
H=p.H;sys.path.insert(0,str(p.context.PIPE/'scheduler_v2'));from processes import process_identity

def main():
 assert sys.argv[1:]==['run'];assert p.adoption()is not None,'WAIT_ROOT_ADOPTION';owner=p.owner();current=process_identity(owner['pid']);assert current is None or current==tuple(owner['identity']),'OWNER_PID_REUSED'
 with(H/'follow.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(H/'FOLLOW_LAUNCH.json').exists(),'NO_FOLLOWER_RETRY';p.context.save(H/'FOLLOW_LAUNCH.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),owner=owner,release=p.pin(H/'RELEASE.json')))
  try:
   while True:
    current=process_identity(owner['pid']);assert current is None or current==tuple(owner['identity']),'OWNER_PID_REUSED';result=p.post_for_controller()
    if result['added']or result['recovered']:
     with(H/'EVENTS.jsonl').open('a')as f:f.write(json.dumps(result,ensure_ascii=False)+'\n')
    if current is None:
     attempt=Path(owner['attempt']);terminal=[p.pin(x)for x in attempt.glob('TERMINAL*.json')]
     p.context.save(H/'TERMINAL.json',dict(status='OWNER_MISSING_NO_TERMINAL_AVAILABLE_SCOPES_POSTED'if not terminal else'AVAILABLE_PASSED_SCOPES_POSTED_OWNER_ENDED_NOT_ALL_GOAL_COMPLETE',owner=owner,owner_terminal=terminal,recovery_posted=p.ID in p.posted_slots(),formal_whole_goal_complete=False));return
    time.sleep(300)
  except BaseException as exc:
   p.context.save(H/'TERMINAL_FAILED.json',dict(status='FOLLOWER_FAILED_PRESERVE_NOT_COMPLETE',error=repr(exc),owner=owner,compute_not_stopped=True));raise
if __name__=='__main__':main()

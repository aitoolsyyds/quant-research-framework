"""One bound detached owner; normal program collection every300s, never restart compute."""
import fcntl,json,os,sys,time
from pathlib import Path
import checkpoint_monthly_post as p
H=p.H;sys.path.insert(0,str(p.context.PIPE/'scheduler_v2'));from processes import process_identity

def main():
 assert sys.argv[1:]==['run']and p.adoption()is not None,'WAIT_ROOT_VALIDATOR';fixed=p.owner()
 with(H/'follow.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(H/'FOLLOW_LAUNCH.json').exists(),'NO_FOLLOWER_RETRY';p.context.save(H/'FOLLOW_LAUNCH.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),owner=fixed,release=p.pin(H/'RELEASE.json')))
  try:
   while True:
    current=process_identity(fixed['pid']);assert current is None or current==tuple(fixed['identity']),'OWNER_PID_REUSED';owner=p.owner();assert owner['pid']==fixed['pid']and owner['identity']==fixed['identity'];result=p.post_for_controller()
    if result['added']or result['recovered']:
     with(H/'EVENTS.jsonl').open('a')as f:f.write(json.dumps(result,ensure_ascii=False)+'\n')
    if current is None:
     terms=[]
     if owner['attempt']:terms=[p.pin(x)for x in Path(owner['attempt']).glob('TERMINAL*.json')]
     checkpoint_terms=[p.pin(x)for x in(p.REC/'native_runs'/p.ID).glob('TERMINAL*.json')]
     p.context.save(H/'TERMINAL.json',dict(status='OWNER_MISSING_WITHOUT_COMPLETE_QUEUE_TERMINAL'if not terms else'AVAILABLE_PASSED_SCOPES_POSTED_OWNER_ENDED_NOT_FULL_GOAL',owner=owner,queue_terminal=terms,checkpoint_terminal=checkpoint_terms,checkpoint_posted=p.ID in p.posted(),formal_whole_goal_complete=False));return
    time.sleep(300)
  except BaseException as error:
   p.context.save(H/'TERMINAL_FAILED.json',dict(status='POSTER_FAILED_PRESERVE_NOT_COMPLETE',owner=fixed,error=repr(error),compute_not_stopped=True));raise
if __name__=='__main__':main()

"""Follow only the eight already-launched Cross26 parents; never launch research work."""
from pathlib import Path
import json,time,os,sys,fcntl,signal
from collect import HERE,EXEC,PIPE,pin,checked,need
import post
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity
INTERVAL=300
POLL=10

def write(name,value,exclusive=False):
 with (HERE/name).open('x' if exclusive else 'w') as f:
  json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())
def append(name,value):
 with (HERE/name).open('a') as f:f.write(json.dumps(value,ensure_ascii=False,sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
def release():
 r=json.loads((HERE/'FOLLOW_RELEASE.json').read_bytes())
 for ref in r['pins']:checked(ref)
 need(r['period_seconds']==300 and len(r['owners'])==8 and len({o['lane'] for o in r['owners']})==8,'EXACT_EIGHT_OWNERS_300_SECONDS')
 return r

def terminal_from_proofs(owner,terminal,exits,jobs):
 """Pure classification. A missing owner alone is never called completion."""
 for e in exits.values():need(e.get('source')=='OWN_SUBPROCESS_WAIT' and type(e.get('native_exit')) is int,'ACTUAL_ORIGINAL_NATIVE_TERMINAL')
 failures=[dict(task=task,phase=phase,native_exit=e.get('native_exit'),reason=e.get('reason')) for (task,phase),e in exits.items() if e.get('native_exit')!=0 or e.get('reason') is not None]
 if failures:return dict(lane=owner['lane'],status='FAILED_NATIVE_PROOF',failures=failures,terminal_record_present=terminal is not None)
 if terminal is None:return dict(lane=owner['lane'],status='OWNER_MISSING',reason='No original lane TERMINAL and no terminal native failure proof')
 expected={(task,phase) for task in jobs for phase in ['compute','check']}
 need(terminal['status']=='OWNED_CROSS26_2010_SCOPES_COMPUTED_CHECKED_NOT_POSTED' and terminal['formal_posted'] is False and terminal['efficacy_authorized'] is False,'ORIGINAL_QUEUE_TERMINAL_SCHEMA')
 need(terminal['scopes']==len(jobs) and terminal['keys']==sum(jobs.values()) and set(exits)==expected,'ORIGINAL_QUEUE_ALL_NATIVE_TERMINALS')
 for e in exits.values():need(e['source']=='OWN_SUBPROCESS_WAIT' and type(e['native_exit']) is int and e['native_exit']==0 and e['reason'] is None,'ACTUAL_ALL_NATIVE_WAIT_ZERO')
 return dict(lane=owner['lane'],status='COMPUTED_CHECKED_TERMINAL',scopes=len(jobs),keys=sum(jobs.values()))

def owners_snapshot(r):
 states=[]
 for owner in r['owners']:
  actual=process_identity(owner['pid'])
  if actual is not None:
   if actual==tuple(owner['identity']):states.append(dict(lane=owner['lane'],status='LIVE',pid=owner['pid']));continue
   states.append(dict(lane=owner['lane'],status='OWNER_MISSING',reason='Recorded PID reused; current process is not the recorded owner'));continue
  lane=Path(owner['directory']);queue=json.loads((lane/'QUEUE.json').read_bytes());jobs={f"cross26.{j['bucket']:02d}.2010":j['keys'] for j in queue['jobs']};exits={}
  for task in jobs:
   for phase in ['compute','check']:
    p=lane/'native'/task/(phase+'.exit.json')
    if p.is_file():
     exit=json.loads(p.read_bytes());launch=json.loads((lane/'native'/task/(phase+'.launch.json')).read_bytes())
     need(exit['pid']==launch['pid'] and exit['identity']==launch['identity'] and launch['argv'][-2:]==[phase,task] and Path(launch['argv'][-3])==lane/'recover.py','ORIGINAL_NATIVE_TERMINAL_IDENTITY')
     exits[(task,phase)]=exit
  p=lane/'TERMINAL.json';terminal=json.loads(p.read_bytes()) if p.is_file() else None
  try:states.append(terminal_from_proofs(owner,terminal,exits,jobs))
  except (ValueError,KeyError,TypeError) as error:states.append(dict(lane=owner['lane'],status='OWNER_MISSING',reason='Terminal proof rejected: '+repr(error)))
 return states

def preflight():
 r=release();states=owners_snapshot(r)
 return dict(status='EXACT_EXISTING_EIGHT_PARENT_FOLLOW_PREFLIGHT',owners=states,period_seconds=INTERVAL,collection_release=pin(HERE/'PREPARATION_RELEASE.json'),research_started=False,official_write=False)

def classify_end(states,result,expected_tasks):
 if any(x['status']=='OWNER_MISSING' for x in states):return 'OWNER_MISSING'
 if any(x['status']=='LIVE' for x in states):return None
 scopes=(result.get('progress') or {}).get('accepted_scopes',{})
 all_posted=set(expected_tasks)<=set(scopes)
 if all(x['status']=='COMPUTED_CHECKED_TERMINAL' for x in states) and all_posted and not result.get('errors'):return 'ALL62_COMPUTED_CHECKED_AND_POSTED'
 return 'PARTIAL_OR_FAILED_NOT_GOAL_COMPLETE'

def main():
 r=release();expected={f"cross26.{j['bucket']:02d}.2010" for o in r['owners'] for j in json.loads((Path(o['directory'])/'QUEUE.json').read_bytes())['jobs']};need(len(expected)==62,'EXACT62_TASKS')
 with (HERE/'follow.lock').open('a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  identity=process_identity(os.getpid());need(identity is not None,'FOLLOWER_REAL_IDENTITY')
  write('FOLLOW_STARTED.json',dict(pid=os.getpid(),identity=identity,owners=r['owners'],period_seconds=INTERVAL,research_started=False,effects=False),True)
  def stop(signum,_frame):
   write('FOLLOW_TERMINAL.json',dict(status='FOLLOWER_STOPPED_BY_SIGNAL',signal=signum,pid=os.getpid(),identity=identity,other_queues_stopped=False,goal_completed=False,effects=False));raise SystemExit(128+signum)
  for signum in [signal.SIGTERM,signal.SIGINT,signal.SIGHUP]:signal.signal(signum,stop)
  due=0;previous_terminal=set();sequence=0;last_result={}
  while True:
   try:states=owners_snapshot(r)
   except Exception as error:
    write('FOLLOW_ISSUE.json',dict(status='OWNER_PROOF_REJECTED',error=repr(error),other_queues_stopped=False,goal_completed=False))
    write('FOLLOW_TERMINAL.json',dict(status='OWNER_MISSING',reason='Owner/native proof rejected',error=repr(error),goal_completed=False,other_queues_stopped=False));return
   terminal_now={x['lane'] for x in states if x['status']!='LIVE'}
   if time.monotonic()>=due or terminal_now!=previous_terminal:
    # Code/control pins rechecked before each expensive collect/post, never rehash product bodies every10s.
    sequence+=1
    try:
     release()
     last_result=post.post_for_controller()
     receipt=dict(sequence=sequence,at=time.time(),owner_states=states,result=last_result,other_queues_stopped=False,effects=False)
     write(f'FOLLOW_POSTED_{sequence:04d}.json',receipt,True);append('FOLLOW_EVENTS.jsonl',dict(sequence=sequence,added=last_result['added'],receipt=pin(HERE/f'FOLLOW_POSTED_{sequence:04d}.json'),owner_states=states))
     if last_result.get('errors'):write('FOLLOW_ISSUE.json',dict(sequence=sequence,status='EVIDENCE_REJECTED_NOT_COUNTED',errors=last_result['errors'],other_queues_stopped=False,goal_completed=False))
    except Exception as error:
     last_result=dict(errors=[dict(status='COLLECTION_OR_PUBLICATION_EXCEPTION',reason=repr(error))]);write('FOLLOW_ISSUE.json',dict(sequence=sequence,error=repr(error),other_queues_stopped=False,goal_completed=False));append('FOLLOW_EVENTS.jsonl',dict(sequence=sequence,status='COLLECTION_OR_PUBLICATION_EXCEPTION',error=repr(error)))
    previous_terminal=terminal_now;due=time.monotonic()+INTERVAL
   status=classify_end(states,last_result,expected)
   if status is not None:
    write('FOLLOW_TERMINAL.json',dict(status=status,pid=os.getpid(),identity=identity,owners=states,post_result=last_result,goal_completed=False,other_queues_stopped=False,effects=False));return
   write('FOLLOW_WAITING.json',dict(pid=os.getpid(),identity=identity,owners=states,next_collection_in_seconds=max(0,due-time.monotonic()),period_seconds=INTERVAL,goal_completed=False,effects=False))
   time.sleep(POLL)
if __name__=='__main__':
 need(sys.argv[1:] in (['preflight'],['run']),'EXACT_FOLLOW_ACTION')
 if sys.argv[1]=='preflight':
  result=preflight();write('FOLLOW_PREFLIGHT.json',result);print(json.dumps(result,ensure_ascii=False))
 else:main()

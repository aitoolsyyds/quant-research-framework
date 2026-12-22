"""One selected-owner follower; original GC collector, original atomic monthly publisher."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os,time,fcntl
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'month61_fresh571_parallel_v1';SOURCE=G/'month61_gc_posting_v2/post.py'
s=importlib.util.spec_from_file_location('_original_gc_publisher',SOURCE);P=importlib.util.module_from_spec(s);s.loader.exec_module(P)
pin,doc,checked,need=P.pin,P.doc,P.checked,P.need
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def event(x):
 with(H/'EVENTS.jsonl').open('a')as f:f.write(json.dumps(x,ensure_ascii=False,sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
def verify():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)

def binding(path):
 path=Path(path);need(path.is_absolute()and path.resolve()==path,'EXACT_OWNER_BINDING_PATH');r=doc(path);plan=doc(Q/'PLAN.json');need(r['queue_ready']==pin(Q/'READY.json')and r['queue_release']==pin(Q/'RELEASE.json')and r['owners'],'EXACT_QUEUE_OWNER_BINDING');known={l['id']:l for l in plan['lanes']};seen=set();out=[]
 for owner in r['owners']:
  lane=owner['lane'];need(lane in known and lane not in seen,'UNIQUE_SELECTED_LANE');seen.add(lane);started=doc(checked(owner['started']));parent=Path(owner['started']['path']).parent
  need(parent.parent==Q/'attempts'and parent.name.startswith(lane+'_')and started['lane']==known[lane]and started['release']==pin(Q/'RELEASE.json')and started['plan']==pin(Q/'PLAN.json')and started['argv']==[str(Q/'run.py'),'run',lane]and type(started['pid'])is int and len(started['identity'])==2,'ACTUAL_SELECTED_LANE_START_IDENTITY')
  scopes=[x['scope']for x in plan['jobs']if int(x['scope'].split('.')[1])in known[lane]['buckets']];out.append(owner|dict(pid=started['pid'],identity=started['identity'],attempt=str(parent),scopes=scopes))
 need(len([s for x in out for s in x['scopes']])==len({s for x in out for s in x['scopes']}),'DISJOINT_OWNER_SCOPE_UNION');return pin(path),out

def records(owners):
 allowed={s for o in owners for s in o['scopes']};original=P.verify_code();fn=FunctionType(P.records.__code__,P.records.__globals__|dict(verify_code=lambda:original|dict(jobs=[x for x in original['jobs']if x['scope']in allowed])));result=fn();need(all(r['scope']in allowed for r in result),'ONLY_SELECTED_OWNER_SCOPES');return result

def owner_state(owner):
 actual=process_identity(owner['pid']);expected=tuple(owner['identity']);folder=Path(owner['attempt'])
 if actual==expected:return dict(lane=owner['lane'],status='LIVE',identity=actual)
 if actual is not None:return dict(lane=owner['lane'],status='OWNER_PID_REUSED_STOP_TRACKING_OLD',actual=actual,expected=expected)
 terminal=folder/'TERMINAL.json';stopped=folder/'STOPPED_SYSTEMIC_OR_UNKNOWN.json'
 if terminal.exists():return dict(lane=owner['lane'],status='TERMINAL_NO_SUCCESS_ASSUMED',terminal=pin(terminal))
 if stopped.exists():return dict(lane=owner['lane'],status='SYSTEMIC_OR_UNKNOWN_STOPPED',terminal=pin(stopped))
 return dict(lane=owner['lane'],status='OWNER_MISSING_NO_TERMINAL_NO_RESTART',expected=expected)

def tick(ref,owners):
 checked(ref);verify();rows=records(owners);scopes=[x['scope']for x in rows];publication=P.v.publish(P.v.shared.CTL,rows);added=publication['added']
 raw=P.v.shared.snapshot(P.v.shared.CTL)['raw'];posted={slot for line in raw[P.v.L.EVENTS].splitlines()for slot in json.loads(line).get('slots',[])};states=[owner_state(x)for x in owners];allowed={s for x in owners for s in x['scopes']};receipt=dict(at=P.v.L.now(),status='POSTED_OR_WAITING',owner_binding=ref,eligible=scopes,added=added,selected_scopes=len(allowed),formally_posted_selected=len(allowed&posted),waiting_or_failed_scopes=sorted(allowed-posted),owners=states,fiscal_index_preserved_by_original_shared_transaction=True,all_keys_independent_arithmetic=False)
 event(receipt);save(H/'receipts'/(str(time.time_ns())+'.json'),receipt);return receipt

def main():
 need(len(sys.argv)==3 and sys.argv[1]in ['plan','run'],'EXACT_CLI');verify();ref,owners=binding(sys.argv[2])
 if sys.argv[1]=='plan':r=records(owners);print(json.dumps(dict(selected_lanes=[x['lane']for x in owners],eligible=[x['scope']for x in r],formal_write=False)));return
 (H/'receipts').mkdir(exist_ok=True)
 with(H/'follower.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);attempt=H/'attempts'/str(time.time_ns());attempt.mkdir(parents=True);save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.argv),runtime_argv=list(sys.orig_argv),release=pin(H/'RELEASE.json'),owner_binding=ref,owners=owners))
  try:
   while True:
    result=tick(ref,owners)
    if all(x['status']!='LIVE'for x in result['owners']):
     save(attempt/'TERMINAL.json',dict(status='SELECTED_LANES_ALL_FORMALLY_POSTED'if not result['waiting_or_failed_scopes']else'PARTIAL_SELECTED_LANES_TERMINAL_OR_OWNER_MISSING',last=result,goal_complete=False));break
    time.sleep(300)
  except BaseException as exc:save(attempt/'FAILED.json',dict(status='FOLLOWER_EVIDENCE_OR_TRANSACTION_FAILURE_NO_RETRY',error=repr(exc),goal_complete=False));raise
if __name__=='__main__':main()

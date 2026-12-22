"""Actual own queue attempt/STARTED/TERMINAL schema. No process mutation or computation."""
from pathlib import Path
import json,hashlib

def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def need(v,m):
 if not v:raise ValueError(m)
def checked(r):need(pin(r['path'])==r,'OWNER_PIN_DRIFT');return Path(r['path'])
def complete_terminal(own,binding):
 own=Path(own).resolve();dispatch=doc(checked(binding['dispatch']));started=doc(checked(binding['started']));need(Path(binding['dispatch']['path'])==own/'ROOT_FULL_DISPATCH.json','EXACT_DISPATCH_PATH');need(dispatch['pid']==started['pid']==binding['pid']and started['identity']==binding['identity']and started['release']==binding['release']==pin(own/'RELEASE.json'),'EXACT_ROOT_OWNER_START_IDENTITY_RELEASE');need(dispatch['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(own/'run.py'),'run'],'FULL_UNBOUNDED_DISPATCH');need(binding['observed_live_identity']==started['identity']and binding['observed_ps_lstart']==dispatch['lstart'],'REAL_DISPATCH_START_OBSERVATION')
 candidates=[]
 for p in own.glob('attempts/*/STARTED.json'):
  s=doc(p)
  if s.get('pid')!=binding['pid']:continue
  need(s.get('identity')==binding['identity']and s.get('release')==binding['release'],'SAME_PID_WRONG_IDENTITY_OR_RELEASE')
  if (p.parent/'TERMINAL.json').exists():candidates.append(p)
 need(len(candidates)==1,'WAIT_OR_REJECT_NONUNIQUE_FULL_TERMINAL');sp=candidates[0];need(pin(sp)==binding['started'],'EXACT_RECORDED_OWNER_ATTEMPT');need(not(sp.parent/'BOUNDED_STOP.json').exists()and not(sp.parent/'TERMINAL_FAILED.json').exists(),'BOUNDED_OR_FAILED_ATTEMPT_NOT_COMPLETE');terminal=sp.parent/'TERMINAL.json';t=doc(terminal);need(t['status']=='ALL64_MOMVOL_OWN_BOUND_CANDIDATES_NATIVE_CHECKED_NOT_FINAL_FACTOR'and t['keys']==489677 and t['formal_credit']==0 and t['final_factor_certified']is False,'ACTUAL_FULL_TERMINAL_SCHEMA')
 plan=doc(own/'PLAN.json');targets={(b['bucket'],i):n for b in plan['buckets']for i,n in enumerate(b['batch_counts'])};need(len(targets)==525 and len(t['records'])==525,'ALL525_RECORDS');seen=set();counts={}
 for r in t['records']:
  k=r['bucket'],r['batch'];need(k in targets and k not in seen and r['keys']==targets[k],'TERMINAL_EXACT_DISJOINT_PLANNED_BATCHES');seen.add(k)
  need(sum(r['counts'].values())==r['keys'],'RECORD_STATE_COUNTS')
  for state,n in r['counts'].items():counts[state]=counts.get(state,0)+n
 reuse=t['reused12'];need(len(reuse['keys'])==len(set(map(tuple,reuse['keys'])))==12,'ORIGINAL12_KEYS');need(sum(reuse['counts'].values())==12,'ORIGINAL12_COUNTS')
 for state,n in reuse['counts'].items():counts[state]=counts.get(state,0)+n
 need(seen==set(targets)and sum(targets.values())+12==489677 and counts==t['counts'],'TERMINAL_FULL489677_COUNTS')
 return dict(terminal=pin(terminal),started=pin(sp),dispatch=binding['dispatch'],identity=started['identity'],release=started['release'])

def bind_collection(actual,collection):
 t=doc(checked(actual['terminal']));need(collection['complete']and collection['keys']==489677 and collection['counts']==t['counts']and not collection['waiting']and not collection['errors'],'ACTUAL_COLLECTION_COMPLETE_COUNTS');need([{k:v for k,v in r.items()if k!='native'}for r in collection['records']]==t['records']and collection['reused12']==t['reused12'],'ACTUAL_FULL_NATIVE_COLLECTION_MATCHES_OWNER_TERMINAL')

"""Original sequential phase supervisor: native gone before Book/cold storage."""
from pathlib import Path
from types import FunctionType
import sys,fcntl,json
import api
H=api.H;G=api.G
O=api.load(G/'technical_finite209_remaining_queue_v2/run.py','_original_finite_phase_for_recursive')
phase=FunctionType(O.phase.__code__,O.phase.__globals__|dict(HERE=H,api=api),O.phase.__name__,O.phase.__defaults__,O.phase.__closure__)

def native(scope,p,kind):
 d=scope/'native'/p['task'];l=api.doc(d/(kind+'.launch.json'));e=api.doc(d/(kind+'.exit.json'));r=api.doc(scope/('NUMERICAL_RESULT.json'if kind=='compute'else'STORAGE_RESULT.json'))
 assert e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==r['pid'] and e['identity']==l['identity'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
 assert l['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope/'recover.py'),kind,p['task']]
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity,group_rss
 assert process_identity(e['pid'])is None and group_rss().get(e['pid'],0)==0,'NATIVE_GROUP_GONE';return dict(launch=api.pin(d/(kind+'.launch.json')),exit=api.pin(d/(kind+'.exit.json')))

def advance(p):
 scope=H/'scopes'/p['id'];done=scope/'ACCEPTED_BLOCK.json'
 if done.exists():
  d=api.doc(done);assert d['native']=={k:native(scope,p,k)for k in ['compute','storage']};api.checked(d['result']);r=api.doc(d['result']['path']);assert r['keys']==p['keys'] and r['original_numeric_samples']==len(p['original_gold_keys'])
  for group in r['groups']:
   cm=api.doc(api.checked(group['commit']));api.checked(group['canonical_source'])
   for ref in list(cm['tables'].values())+[cm['window']]:api.checked(ref)
  for item in r['full_block_capacity']['inherited_capacity_sources']:
   cm=api.doc(api.checked(item['commit']));api.checked(item['source'])
   for ref in list(cm['tables'].values())+[cm['window']]:api.checked(ref)
  api.annual_guard(p);return d
 assert not(scope/'native').exists()and not(scope/'canonical').exists()and not(scope/'stored').exists(),'NO_PARTIAL_FAILED_RETRY'
 phase(scope,'compute');n=native(scope,p,'compute');r=api.doc(scope/'NUMERICAL_RESULT.json');assert r['keys']==p['keys']and r['same_runtime_and_pool']and not r['book_constructed']and not r['cold_QA_called']
 phase(scope,'storage');s=native(scope,p,'storage');stored=api.doc(scope/'STORAGE_RESULT.json');assert stored['keys']==p['keys']and stored['original_numeric_samples']==len(p['original_gold_keys'])and len(stored['groups'])==77*len(p['days'])and stored['full_block_capacity']['full_block_keys']==316*len(p['original_dates']);result=dict(id=p['id'],keys=p['keys'],original_samples=stored['original_numeric_samples'],native=dict(compute=n,storage=s),result=api.pin(scope/'STORAGE_RESULT.json'),formal_credit=0);api.save(done,result);return result

def main():
 assert sys.argv[1:]in [['preflight'],['pilot'],['continue']];mode=sys.argv[1];master=api.control()
 if mode=='preflight':
  for p in master['blocks']:api.preflight(H/'scopes'/p['id']);api.bound(H/'scopes'/p['id'])
  print('STATIC_RECURSIVE62_BLOCKS247_DAYS26429_KEYS_NO_FORMULA');return
 selection=api.doc(H/'ROOT_SELECTION.json');assert selection['release']==api.pin(H/'RELEASE.json')and selection['plan']==api.pin(H/'PLAN.json')
 blocks=master['blocks'][:1]if mode=='pilot'else master['blocks'];assert selection['allowed_blocks']==[p['id']for p in blocks]
 if mode=='continue':
  a=api.doc(H/'ROOT_PILOT_ADOPTION.json');assert a['status']=='ROOT_RECURSIVE428_PILOT_COLD0_ADOPTED_CONTINUE_SINGLE_LANE'and a['pilot']==api.pin(H/'scopes/block_244/ACCEPTED_BLOCK.json')and a['release']==api.pin(H/'RELEASE.json')
 with(H/'QUEUE.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);records=[]
  try:
   for p in blocks:api.annual_guard(p);records.append(advance(p));(H/'PROGRESS.json').write_text(json.dumps(dict(blocks=len(records),keys=sum(r['keys']for r in records),formal_credit=0),indent=2))
   api.save(H/('PILOT_TERMINAL.json'if mode=='pilot'else'TERMINAL.json'),dict(status='RECURSIVE_SELECTED_BLOCKS_COLD0_WAIT_ROOT_NOT_FULL265',records=records,keys=sum(r['keys']for r in records),formal_credit=0))
  except BaseException as e:
   if not(H/'FAILED.json').exists():api.save(H/'FAILED.json',dict(error=repr(e),retry=False))
   raise
if __name__=='__main__':main()

"""Single lane, original total1GiB supervisor; only current scope metadata retained."""
from pathlib import Path
from types import FunctionType
import ast,fcntl,json,sys
import api
H=api.H;G=api.G
O=api.load(G/'technical_finite209_remaining_queue_v2/run.py','_original_total_phase_recovery')
source=__import__('inspect').getsource(O.phase);before="api.doc(scope/'PLAN.json')['task']";after="api.scope(scope)[0]['task']";assert source.count(before)==1
ns=O.phase.__globals__|dict(HERE=H,api=api);exec(compile(source.replace(before,after),O.__file__+':small_scope_metadata','exec'),ns);phase=ns['phase']
N=api.load(api.V1/'run.py','_original_recursive_native_receipt');native=FunctionType(N.native.__code__,vars(N)|dict(H=H,G=G,api=api),N.native.__name__)

def cold_verified(scope,p):
 chain={k:native(scope,p,k)for k in ['compute','storage']};r=api.doc(scope/'STORAGE_RESULT.json');assert r['keys']==p['keys']and r['original_numeric_samples']==len(p['original_gold_keys'])and len(r['groups'])==77*len(p['days'])and r['full_block_capacity']['full_block_keys']==316*len(p['original_dates'])
 for group in r['groups']:
  cm=api.doc(api.checked(group['commit']));assert cm['source_group']['day']in p['days']
  for ref in list(cm['tables'].values())+[cm['window']]:api.checked(ref)
 for item in r['full_block_capacity']['inherited_capacity_sources']:
  cm=api.doc(api.checked(item['commit']));api.checked(item['source'])
  for ref in list(cm['tables'].values())+[cm['window']]:api.checked(ref)
 return chain,r

def cleanup(scope,p):
 import cleanup as C
 chain,r=cold_verified(scope,p)
 return C.remove_new(scope,r,chain,api)

def accepted(scope,p):
 chain,r=cold_verified(scope,p);done=api.doc(scope/'ACCEPTED_BLOCK.json');assert done['native']==chain and done['result']==api.pin(scope/'STORAGE_RESULT.json')and done['cleanup']==api.pin(scope/'NEW_RAW_CLEANUP.json');cleanup(scope,p);api.annual_guard(p);return done

def advance(scope,p):
 if(scope/'ACCEPTED_BLOCK.json').exists():return accepted(scope,p)
 assert not(scope/'native').exists()and not(scope/'canonical').exists()and not(scope/'stored').exists(),'NO_PARTIAL_FAILED_AUTO_RETRY'
 phase(scope,'compute');n=native(scope,p,'compute');r=api.doc(scope/'NUMERICAL_RESULT.json');assert r['keys']==p['keys']and r['same_runtime_and_pool']and not r['book_constructed']and not r['cold_QA_called']
 phase(scope,'storage');chain,stored=cold_verified(scope,p);cleanup_ref=cleanup(scope,p)
 result=dict(id=p['id'],keys=p['keys'],original_samples=stored['original_numeric_samples'],native=chain,result=api.pin(scope/'STORAGE_RESULT.json'),cleanup=cleanup_ref,inherited_failed_native_artifacts=api.pin(H/'CANONICAL_INSPECTION.json')if p['id']=='block_244'else None,formal_credit=0)
 api.save(scope/'ACCEPTED_BLOCK.json',result);api.annual_guard(p);return result

def main():
 assert sys.argv[1:]in [['preflight'],['pilot'],['continue']];mode=sys.argv[1];idx=api.control(mode!='preflight');rows=idx['scopes'];del idx
 if mode=='preflight':
  for row in rows:api.preflight(H/'scopes'/row['id'],False)
  print('STATIC62_BLOCKS247_DATES26429_KEYS_NO_FORMULA');return
 selection=api.doc(H/'ROOT_SELECTION.json');chosen=rows[:1]if mode=='pilot'else rows
 assert selection['release']==api.pin(H/'RELEASE.json')and selection['scope_index']==api.pin(H/'SCOPE_INDEX.json')and selection['allowed_blocks']==[r['id']for r in chosen]
 if mode=='continue':
  a=api.doc(H/'ROOT_PILOT_ADOPTION.json');assert a['status']=='ROOT_RECURSIVE428_RECOVERY_COLD0_ADOPTED_CONTINUE_SINGLE_LANE'and a['pilot']==api.pin(H/'scopes/block_244/ACCEPTED_BLOCK.json')and a['release']==api.pin(H/'RELEASE.json')
 with(H/'QUEUE.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);records=[]
  try:
   for row in chosen:
    scope=H/'scopes'/row['id'];p=api.preflight(scope);records.append(advance(scope,p));del p
    api.save(H/('PROGRESS_%02d.json'%len(records)),dict(blocks=len(records),keys=sum(r['keys']for r in records),formal_credit=0))
   api.save(H/('PILOT_TERMINAL.json'if mode=='pilot'else'TERMINAL.json'),dict(status='RECURSIVE_SELECTED_BLOCKS_COLD0_WAIT_ROOT_NOT_FULL265',records=records,keys=sum(r['keys']for r in records),formal_credit=0))
  except BaseException as e:
   if not(H/'FAILED.json').exists():api.save(H/'FAILED.json',dict(error=repr(e),retry=False))
   raise
if __name__=='__main__':main()

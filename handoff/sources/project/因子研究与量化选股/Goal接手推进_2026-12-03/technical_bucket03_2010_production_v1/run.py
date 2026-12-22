"""One adopted scope, original CLI and original queue, no all960 restart."""
from pathlib import Path
import sys,os,json,importlib.util,fcntl,subprocess,time
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'technical_generic_execution_queue_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
sys.path.insert(0,str(Q));import evidence as E
assert Path(E.__file__).resolve()==Q/'evidence.py','EXACT_LOCAL_EVIDENCE_MODULE'
R=load(Q/'run.py','_original_single_scope_queue');assert R.GEN==E.GEN and R.verify_expected is E.verify_expected,'EXACT_ORIGINAL_QUEUE_EVIDENCE_BINDING'

def setup():
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:E.checked(ref)
 p=json.loads((H/'PLAN.json').read_text());item=p['scope'];o=Path(item['write_path']);assert item['bucket']==3 and item['year']=='2010'and o==E.GEN/'scopes/bucket_03/2010','EXACT_SINGLE_SCOPE_OWNER'
 root=json.loads(E.checked(p['root_expectation']).read_text());assert root['status']=='ROOT_64_EXPECTATIONS_ADOPTED_NOT_PRODUCTION'and root['scopes']==64 and root['whole_native_input_QA_claimed']is False,'ROOT_ACTUAL_BATCH_ADOPTION'
 batch=json.loads(E.checked(p['batch_terminal']).read_text());record=json.loads(E.checked(p['batch_scope_result']).read_text());assert record in batch['records']and record['bucket']==3 and record['year']=='2010'and record['keys']==item['keys']and record['samples']==56 and record['expected']==E.pin(o/'EXPECTED_READY.json')and record['release']==E.pin(o/'PRODUCTION_RELEASE.json'),'EXACT_ADOPTED_BATCH_SCOPE_CLOSURE'
 context=E.verify_expected(item);assert context[0]==o and context[3]['sample_cases']==56 and len(context[2]['targets'])==item['natives']
 first=p['first_native'];assert first==107907 and len([x for x in context[5]if x['key'][1]==f'SHARADAR:{first}'])==16,'ORIGINAL_PRESPECIFIED_NATIVE16'
 return p,item,o,context

def capacity(a):
 while True:
  v=[]
  for i in range(3):
   v.append(sum(float(x)for x in subprocess.check_output(['ps','-axo','%cpu='],text=True).split()))
   if i<2:time.sleep(5)
  with(a/'CPU_WINDOWS.jsonl').open('a')as f:f.write(json.dumps(dict(at=time.time(),cpu=v,allowed=max(v)<=1650))+'\n')
  if max(v)<=1650:return
  time.sleep(15)

def main():
 assert sys.argv[1:]in [['preflight'],['pilot'],['continue']];mode=sys.argv[1];p,item,o,context=setup()
 if mode=='preflight':
  assert not(o/'runs').exists()and not any((o/'native').glob('107907*')) and not(o/'CHECK_107907.json').exists(),'NO_PRIOR_PRODUCTION'
  with(o/'owner.lock').open('a')as lock:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  print(json.dumps(dict(status='ACTUAL_ORIGINAL_METADATA_EXPECTED_QUEUE_FRONTDOOR0_NOT_FACTOR',scope=item,first_native=107907,samples=16,producer_full_input_checks_required=True)));return
 with(H/'scope_dispatch.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);a=H/mode;a.mkdir(exist_ok=False);capacity(a)
  R.write(a/'STARTED.json',dict(pid=os.getpid(),identity=R.process_identity(os.getpid()),argv=list(sys.orig_argv),scope=item,release=E.pin(H/'RELEASE.json')),True)
  try:
   if mode=='pilot':
    assert not R.has_native_attempt(o,p['first_native']),'NO_RETRY_PRIOR_NATIVE'
    R.action(a,item,'native',p['first_native']);record=E.verify_native(item,p['first_native'],context)
    R.write(a/'TERMINAL.json',dict(status='ONE_ORIGINAL_NATIVE_YEAR_CHECK0_NOT_FULL_SCOPE_WAIT_ROOT',record=record,keys=record['keys'],samples=record['samples'],formal_credit=0),True)
   else:
    first=json.loads((H/'pilot/TERMINAL.json').read_text());assert first['record']==E.verify_native(item,p['first_native'],context),'REAL_PILOT_NATIVE0_REQUIRED'
    result=R.execute_scope(a,item,H/'scope_evidence');R.write(a/'TERMINAL.json',result,True)
  except BaseException as e:R.write(a/'FAILED.json',dict(error=repr(e),retry=False,formal_credit=0),True);raise
if __name__=='__main__':main()

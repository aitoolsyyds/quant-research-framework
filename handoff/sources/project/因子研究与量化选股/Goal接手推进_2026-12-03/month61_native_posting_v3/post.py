"""Accept exact standalone annual native receipts using the original monthly transaction."""
from pathlib import Path
import json,hashlib,importlib.util,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03'
source=PIPE/'validation/month61_annual_posting_v2/post.py';assert hashlib.sha256(source.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f'
spec=importlib.util.spec_from_file_location('_original_monthly_transaction',source);v=importlib.util.module_from_spec(spec);spec.loader.exec_module(v);S=v.shared

def pin(path):
 with path.open('rb') as f:digest=hashlib.file_digest(f,'sha256').hexdigest()
 return dict(path=str(path),bytes=path.stat().st_size,sha256=digest)
def verify_pin(ref):
 p=Path(ref['path']);got=pin(p);assert got['sha256']==ref['sha256'] and ('bytes' not in ref or got['bytes']==ref['bytes']),'SOURCE_OR_PAYLOAD_PIN_DRIFT';return p

def verify(home,scope,axis):
 node_path=home/(scope+'.native_plan.json');node=json.loads(node_path.read_bytes());bucket,year=map(int,scope.split('.')[1:]);row=axis[bucket,year]
 assert row['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and row['overlay_keys']==0 and not row['official_receipts']
 for ref in node['task']['inputs']+node['code_pins']:verify_pin(ref)
 folder=home/'native_state/attempts'/scope;receipt_path=folder/'check-001/receipt.json';r=json.loads(receipt_path.read_bytes());counts=dict(structure=dict(mode='full',checked=row['keys'],expected=row['keys'],differences=0),numeric=dict(mode='prespecified_sample',checked=row['source_expectation_keys'],expected=row['source_expectation_keys'],differences=0))
 assert r['task_id']==scope==node['task']['id'] and r['task_identity']==node['identity'] and r['status']=='passed' and r['complete'] is True
 sc=r['scope'];assert sc['family']=='MONTH61' and sc['bucket']==bucket and sc['year']==year and sc['stage']=='calculation_correctness_only' and sc['efficacy_authorized'] is False
 assert sc['full_key_sha256']==row['full_key_sha256'] and sc['sample_key_sha256']==row['source_expectation_keys_sha256'] and r['observed']['counts']==counts and r['comparison']['passed'] is True
 assert r['comparison']['abs']==1e-12 and r['comparison']['rel']==1e-10
 for ref in r['observed']['pins']+r['artifacts']:verify_pin(ref)
 native={}
 for phase in ['compute','check']:
  p=folder/(phase+'-001/exit.json');e=json.loads(p.read_bytes());assert type(e['native_exit']) is type(e['supervisor_exit']) is int and e['phase']==phase and e['attempt']==1 and e['native_exit']==e['supervisor_exit']==0 and e['reason'] is None and e['sqlite_written'] is False
  for ref in e['proofs'].values():verify_pin(ref)
  native[phase]=dict(exit=pin(p),pid=e['pid'],wall_seconds=e['wall_seconds'])
 return dict(scope=scope,formal_keys=row['keys'],independent_samples=row['source_expectation_keys'],acceptance=pin(receipt_path),inventory=pin(S.INVENTORY),receipt=pin(receipt_path),native=native,full_key_sha256=sc['full_key_sha256'],sample_key_sha256=sc['sample_key_sha256'],all_keys_independent_arithmetic=False,effects=False)

def records():
 inv,_=S.doc(S.INVENTORY,S.INV_SHA);axis={(r['bucket'],r['year']):r for r in inv['rows']};posted={s for line in S.snapshot(S.CTL)['raw'][v.L.EVENTS].splitlines() for s in json.loads(line).get('slots',[])};out=[]
 for home in [GOAL/'month61_bucket15_native',GOAL/'month61_remaining_native']:
  for path in sorted((home/'native_state/attempts').glob('*/check-001/receipt.json')):
   scope=path.parent.parent.name
   if scope not in posted and (path.parent/'exit.json').is_file():out.append(verify(home,scope,axis))
 return out
if __name__=='__main__':
 r=records();action=sys.argv[1]
 if action=='plan':result=dict(eligible=[x['scope'] for x in r],keys=sum(x['formal_keys'] for x in r),official_write=False)
 elif action=='post':result=v.publish(S.CTL,r)
 else:raise ValueError('action')
 print(json.dumps(result,ensure_ascii=False,sort_keys=True))

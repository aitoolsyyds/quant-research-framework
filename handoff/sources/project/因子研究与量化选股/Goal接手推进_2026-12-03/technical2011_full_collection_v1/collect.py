"""Collect all actual native receipts and immutable output pins; no arithmetic replay."""
from pathlib import Path
from collections import Counter
import json,hashlib,datetime
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;META=BASE/'technical2011_bucket44_v1'
CHECKED={}
def pin(path):
 p=Path(path);h=hashlib.sha256();n=0
 with p.open('rb') as f:
  for raw in iter(lambda:f.read(2<<20),b''):h.update(raw);n+=len(raw)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def checked(ref):
 path=Path(ref['path']);assert path.is_absolute() and path.resolve()==path and path.is_relative_to(BASE.parent) and 'dependency_windows' not in path.name
 old=CHECKED.get(str(path))
 if old is None:old=pin(path);CHECKED[str(path)]=old
 assert old==ref,'IMMUTABLE_ARTIFACT_DRIFT:'+str(path)
 return path
def document(ref):return json.loads(checked(ref).read_text())
def exited(path):
 r=json.loads(path.read_text());assert r['native_exit']==0 and r['reason'] is None and r['source']=='OWN_SUBPROCESS_WAIT';return pin(path)
def main():
 target=json.loads((META/'TARGETS.json').read_text());expected=json.loads((META/'EXPECTED_READY.json').read_text());wanted=expected['expected_rows']+expected['stc_expected_rows'];assert len(wanted)==52
 queues=[BASE/f'technical2011_bucket44_queue_{i}_v1' for i in [1,2]];ownership={122988:BASE/'technical2011_bucket44_native_v2'};queue_rows={}
 for q in queues:
  for ref in json.loads((q/'RELEASE.json').read_text())['pins']:checked(ref)
  terminal=json.loads((q/'TERMINAL.json').read_text());progress=json.loads((q/'PROGRESS.json').read_text());jobs=json.loads((q/'QUEUE.json').read_text())['jobs'];assert terminal['status']=='OWNED_2011_NATIVE_QUEUE_COMPUTED_CHECKED_NOT_POSTED' and terminal['natives']==len(progress)==len(jobs)==20
  assert {r['native'] for r in jobs}=={r['native'] for r in progress} and terminal['keys']==sum(r['keys'] for r in jobs)
  for row in progress:
   n=row['native'];assert n not in ownership;ownership[n]=q;queue_rows[n]=row
 assert {int(n) for n in target['targets']}==set(ownership) and len(ownership)==41
 states=Counter();records=[];samples=0;keys=0
 for n,q in sorted(ownership.items()):
  days=target['targets'][str(n)];receipt_path=META/f'CHECK_{n}.json';receipt=json.loads(receipt_path.read_text());assert receipt['native']==n and receipt['expected']==pin(META/'EXPECTED_READY.json')
  if n in queue_rows:assert queue_rows[n]['check']==pin(receipt_path)
  counts=receipt['counts'];required=sum(r['key'][1]==f'SHARADAR:{n}' and r['key'][0] in days for r in wanted);assert counts['structure']==dict(mode='full',checked=316*len(days),expected=316*len(days),differences=0) and counts['numeric']==dict(mode='prespecified_sample',checked=required,expected=required,differences=0)
  check_exit=exited(q/'native'/str(n)/'check.exit.json');segments=sorted((q/'native').glob(f'{n}_segment*/compute.exit.json'));assert segments
  phase_pins=[exited(f) for f in segments];sample_logs=json.loads((q/'native'/str(n)/'check.log').read_text());assert sample_logs==receipt
  root=document(receipt['ready']);assert root['keys']==316*len(days) and len(root['natives'])==1 and root['effects'] is False
  nr=document(root['natives'][0]);assert nr['binding']==root['binding'] and nr['keys']==root['keys'];assert len(nr['blocks'])==(len(days)+3)//4
  native_states=Counter()
  for ref in nr['blocks']:
   block=document(ref);assert block['native']==n and block['binding']==nr['binding'];checked(block['window']);native_states.update(block['states'])
   for table in block['tables'].values():checked(table)
  assert dict(native_states)==nr['states']==root['states'];states.update(native_states);keys+=root['keys'];samples+=required
  records.append(dict(native=n,keys=root['keys'],samples=required,receipt=pin(receipt_path),check_exit=check_exit,compute_exits=phase_pins,ready=receipt['ready']))
 assert keys==target['component_keys']==3061408 and samples==52 and sum(states.values())==keys
 result=dict(status='ALL41_NATIVE2011_BUCKET44_STRUCTURE_AND52_PRESPECIFIED_CASES_COLLECTED_NOT_FORMALLY_POSTED',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),year='2011',bucket=44,natives=41,keys=keys,samples=samples,states=dict(states),sources=265,components=316,records=records,expected=pin(META/'EXPECTED_READY.json'),targets=pin(META/'TARGETS.json'),scope=pin(META/'SCOPE_READY.json'),unique_artifact_pins_verified=len(CHECKED),reused_initial948_keys=True,all_keys_independent_arithmetic=False,full_history_complete=False,formal_posted=False,efficacy_authorized=False,effects=False)
 with (HERE/'FINAL_ROOT_ACCEPTANCE.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps({k:v for k,v in result.items() if k not in ['records','expected','targets','scope']},ensure_ascii=False))
if __name__=='__main__':main()

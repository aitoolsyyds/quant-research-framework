"""Verify exact two source-preserving transfers and native annual checks before posting."""
from pathlib import Path
import ast,json,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;HOME=GOAL/'month61_partial_transfer_v2'
source=GOAL/'month61_native_posting_v3/post.py'
release=json.loads((HERE/'RELEASE.json').read_bytes())
for ref in release['pins']:
 path=Path(ref['path']);raw=path.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'COLLECTOR_RELEASE_DRIFT'
spec=importlib.util.spec_from_file_location('_partial_native_month_collector',source);original=importlib.util.module_from_spec(spec);spec.loader.exec_module(original)
PIPE=original.PIPE;S=original.S;v=original.v
plans=json.loads((HOME/'PLANS_READY.json').read_bytes());jobs={j['scope']:j for j in plans['jobs']};assert set(jobs)=={'month61.12.2012','month61.12.2013'}
raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='verify');function=ast.get_source_segment(raw,node)
old="assert row['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and row['overlay_keys']==0 and not row['official_receipts']"
new="assert scope in ALLOWED and home==HOME and row['route']=='HELD_OLD_PAUSED_WAVE' and row['legacy_start_evidence'] is not None and row['overlay_keys']==0 and not row['official_receipts']"
assert function.count(old)==1;function=function.replace(old,new)
namespace=vars(original)|dict(ALLOWED=set(jobs),HOME=HOME);exec(compile(function,str(source)+':exact_two_partial_route_only','exec'),namespace)
base_verify=namespace['verify']

def verify(scope,axis):
 job=jobs[scope];original.verify_pin(job['plan']);node=json.loads(Path(job['plan']['path']).read_bytes());record=base_verify(HOME,scope,axis)
 audit_path=GOAL/'month61_legacy_transfer_v1/PARTIAL_READBACK.json';audit_ref,=[r for r in node['task']['inputs'] if r['path']==str(audit_path)];original.verify_pin(audit_ref)
 source_record,=(r for r in json.loads(audit_path.read_bytes())['records'] if r['scope']==scope)
 out=HOME/'runs'/scope;transfer_path=out/'PARTIAL_TRANSFER.json';transfer=json.loads(transfer_path.read_bytes())
 assert transfer['scope']==scope and transfer['legacy_identity']==source_record['legacy_identity'] and transfer['retained_keys']==source_record['committed_keys']==job['retained_keys']
 assert transfer['formula_changes'] is transfer['old_files_modified'] is transfer['effects'] is False and transfer['original_wire_verifier_passed'] is True
 assert len(transfer['moved'])==len(source_record['parts'])
 expected={r['path']:r for r in source_record['members']};parts=set();retained=0
 for moved in transfer['moved']:
  ref=moved['source'];assert expected[ref['path']]==ref;source_path=original.verify_pin(ref);old_commit=json.loads(source_path.read_bytes());part=old_commit['part'];assert part in source_record['parts'] and part not in parts;parts.add(part)
  target=original.verify_pin(moved['relocated']);assert target==out/'baseline'/part/'commit.json';new_commit=json.loads(target.read_bytes());projected=json.loads(json.dumps(old_commit))
  for kind,body in old_commit['files'].items():
   assert expected[body['path']]==body;original.verify_pin(body);new_body=new_commit['files'][kind];assert Path(new_body['path'])==target.parent/(kind+'.parquet')
   assert {k:x for k,x in new_body.items() if k!='path'}=={k:x for k,x in body.items() if k!='path'};original.verify_pin(new_body);projected['files'][kind]=new_body
  projected['coordinate_pins']=[]
  for body,new_body in zip(old_commit['coordinate_pins'],new_commit['coordinate_pins'],strict=True):
   assert expected[body['path']]==body;original.verify_pin(body);assert Path(new_body['path'])==out/'native_coordinates'/Path(body['path']).name
   assert {k:x for k,x in new_body.items() if k!='path'}=={k:x for k,x in body.items() if k!='path'};original.verify_pin(new_body)
   assert json.loads(Path(new_body['path']).with_suffix('.json').read_bytes())==new_body;projected['coordinate_pins'].append(new_body)
  assert new_commit==projected and new_commit['identity']==transfer['legacy_identity'] and moved['keys']==old_commit['keys']
  retained+=moved['keys']
 assert parts==set(source_record['parts']) and retained==job['retained_keys']
 ready_path=out/'producer_attempts/001/RESULT_READY.json';ready=json.loads(ready_path.read_bytes());counts=ready['input_io']['counts']
 assert ready['scope']==scope and ready['task_identity']==node['identity'] and ready['input_io']['identity']==transfer['legacy_identity']
 assert counts['skipped_existing_keys']==retained and counts.get('new_keys',0)+retained==record['formal_keys']
 record['partial_transfer']=dict(evidence=original.pin(transfer_path),source_audit=audit_ref,retained_keys=retained,new_keys=counts.get('new_keys',0),original_commits=[m['source'] for m in transfer['moved']],source_bytes_unchanged=True,formula_changes=False,effects=False)
 return record

def records():
 inv,_=S.doc(S.INVENTORY,S.INV_SHA);axis={(r['bucket'],r['year']):r for r in inv['rows']};posted={s for line in S.snapshot(S.CTL)['raw'][v.L.EVENTS].splitlines() for s in json.loads(line).get('slots',[])};out=[]
 for scope in jobs:
  receipt=HOME/'native_state/attempts'/scope/'check-001/receipt.json'
  if scope not in posted and receipt.is_file() and (receipt.parent/'exit.json').is_file():out.append(verify(scope,axis))
 return out
if __name__=='__main__':
 r=records();print(json.dumps(dict(eligible=[x['scope'] for x in r],keys=sum(x['formal_keys'] for x in r),official_write=False),ensure_ascii=False))

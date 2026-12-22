"""Final full-key census and payload integrity audit; no Beta arithmetic rerun."""
from pathlib import Path
import json,hashlib,sys,sqlite3,collections,math
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03';BASE=PIPE/'beta_representative_run_v1'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from contracts import load_plan
from pipeline import checked_receipt

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def verify(ref):
 p=Path(ref['path']);actual=pin(p);assert actual['sha256']==ref['sha256'] and ('bytes' not in ref or actual['bytes']==ref['bytes']),'PIN_DRIFT';return p

def main():
 complete_path=HERE/'COMPLETE.json';complete=json.loads(complete_path.read_bytes());assert complete['buckets']==64 and complete['keys']==489677 and complete['status']=='ROOT_FULL_BETA_TARGET_AXIS_READBACK_PASSED_NOT_FORMALLY_POSTED'
 activation_path=BASE/'activation.json';activation=json.loads(activation_path.read_bytes());scope=json.loads(verify(activation['scope']).read_bytes());assert activation['real_enabled'] is True and activation['efficacy_authorized'] is False and activation['project_version']==scope['project_version']
 for ref in activation['code']:verify(ref)
 _,_,nodes,_=load_plan(HERE.parent/'beta126_preparation/config.json',HERE.parent/'beta126_preparation/policy.json')
 with sqlite3.connect((BASE/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
  db.row_factory=sqlite3.Row;rows={r['id']:dict(r) for r in db.execute('select * from tasks')}
 assert len(rows)==126 and all(r['state']=='passed' for r in rows.values())
 components=[]
 for record in complete['records']:
  components.append(record)
  if 'representative' in record:components.append(record['representative'])
 assert len(components)==65 and len({r['task'] for r in components})==65
 counters=collections.defaultdict(collections.Counter);coordinates=collections.defaultdict(set);states=collections.Counter();proofs=[];sample_cases=0;references={}
 for record in components:
  task=record['task'];spec=activation['tasks'][task];bucket=spec['bucket'];expected=sum(scope['target_counts'][str(bucket)][m] for m in spec['months']);row=rows[task];node=nodes[task]
  receipt=verify(record['receipt']);assert checked_receipt(receipt,node)==row['result_identity'] and row['identity']==node['identity'];r=json.loads(receipt.read_bytes());assert r['observed']['counts']['structure']==dict(mode='full',checked=expected,expected=expected,differences=0)
  sample_cases+=r['observed']['counts']['numeric']['checked'];assert r['observed']['counts']['numeric']['differences']==0
  for phase,ref in record['native'].items():
   e=json.loads(verify(ref).read_bytes());assert e['phase']==phase and e['native_exit']==e['supervisor_exit']==0 and e['reason'] is None
   for proof in e['proofs'].values():verify(proof)
  manifest_path=verify(record['manifest']);manifest=json.loads(manifest_path.read_bytes());identity=manifest['bound']['identity'];assert identity['scheduler_identity']==node['identity'] and identity['task']==task and identity['activation_sha256']==pin(activation_path)['sha256']
  for directory,ref in identity['references'].items():
   path=Path(directory)/'manifest.json';assert pin(path)['sha256']==ref['manifest_sha256'];receipt=BASE/'state/attempts'/Path(directory).name/'check-001/receipt.json';assert pin(receipt)['sha256']==ref['receipt_sha256'];references[directory]=ref
  count=0
  for unit,meta in manifest['units'].items():
   folder=manifest_path.parent/'units'/unit;commit=folder/'COMMIT.json';assert pin(commit)['sha256']==meta['commit_sha256'];cm=json.loads(commit.read_bytes());assert cm=={k:v for k,v in meta.items() if k!='commit_sha256'} and cm['identity']==identity
   body=folder/'payload.json';ref=dict(path=str(body),bytes=cm['payload_bytes'],sha256=cm['payload_sha256']);values=json.loads(verify(ref).read_bytes())
   for value in values:
    month=value['month'];native=value['permaticker'];key=(month,native)
    assert native%64==bucket and month in spec['months'] and key not in coordinates[bucket]
    assert value['source_id']==scope['source'] and value['source_version']==scope['source_version'] and value['definition_version']==scope['project_version']
    finite=value['status']=='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT';assert (value['value'] is not None)==finite and value['actual_available_at'] is value['actual_published_at'] is None
    if finite:assert math.isfinite(value['value']) and value['pairs']>=72
    assert 0<=value['window_observed_rows']<=120
    coordinates[bucket].add(key);counters[bucket][month]+=1;states[value['status']]+=1;count+=1
  assert count==expected;proofs.append(dict(task=task,keys=count,receipt=record['receipt'],manifest=record['manifest']))
 for bucket in range(64):assert dict(counters[bucket])==scope['target_counts'][str(bucket)]
 assert sum(map(len,coordinates.values()))==489677 and sample_cases==complete['sample_cases']==12385
 report=dict(status='FULL_BETA_PROJECT_VARIANT192_MONTHS64_BUCKETS_ROOT_CORRECTNESS_ACCEPTED',source=scope['source'],source_version=scope['source_version'],project_version=scope['project_version'],months=192,start='2010-01',end='2025-12',buckets=64,keys=489677,prespecified_numeric_or_state_cases=sample_cases,states=dict(states),disjoint_target_components=65,all126_native_tasks_passed=True,shared_reference_tasks_excluded_from_factor_keys=True,scope=activation['scope'],activation=pin(activation_path),complete=pin(complete_path),components=proofs,all_keys_independent_arithmetic=False,strict_historical_pit=False,efficacy_started=False,effects=False)
 (HERE/'FINAL_ROOT_ACCEPTANCE.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items() if k not in ['components','scope','activation','complete']},ensure_ascii=False))
if __name__=='__main__':main()

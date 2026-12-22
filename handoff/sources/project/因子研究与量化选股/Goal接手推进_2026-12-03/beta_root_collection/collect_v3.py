"""Read back completed Beta targets; never mix market tasks with signal-key coverage."""
from pathlib import Path
import json,sys,hashlib,sqlite3,time,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03';BASE=PIPE/'beta_representative_run_v1'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from contracts import load_plan;from pipeline import checked_receipt;from processes import process_identity
CACHE={}
def verify(path,digest,size=None):
 path=Path(path);st=path.stat();key=(str(path),st.st_size,st.st_mtime_ns,st.st_ino,digest)
 if key not in CACHE:
  with path.open('rb') as f:assert hashlib.file_digest(f,'sha256').hexdigest()==digest,'BETA_PIN_DRIFT'
  CACHE[key]=True
 assert size is None or st.st_size==size
 return path

def one(task,node,scope,row):
 spec=ACTIVATION['tasks'][task];bucket=spec['bucket'];expected=sum(scope['target_counts'][str(bucket)][m] for m in spec['months']);folder=BASE/'state/attempts'/task;path=folder/'check-001/receipt.json';assert checked_receipt(path,node)==row['result_identity'];r=json.loads(path.read_bytes());assert r['observed']['counts']['structure']==dict(mode='full',checked=expected,expected=expected,differences=0);samples={(m,n) for b,m,n in scope['comparison']['sample_keys'] if b==bucket and m in spec['months']};sample_count=expected if spec['representative'] else len(samples);assert r['observed']['counts']['numeric']==dict(mode='prespecified_sample',checked=sample_count,expected=sample_count,differences=0)
 for ref in r['observed']['pins']+r['artifacts']:verify(ref['path'],ref['sha256'],ref.get('bytes'))
 exits={}
 for phase in ['compute','check']:
  p=folder/(phase+'-001/exit.json');e=json.loads(p.read_bytes());assert type(e['native_exit']) is int and e['native_exit']==e['supervisor_exit']==0 and e['reason'] is None
  for ref in e['proofs'].values():verify(ref['path'],ref['sha256'],ref.get('bytes'))
  exits[phase]=dict(path=str(p),sha256=hashlib.sha256(p.read_bytes()).hexdigest())
 out=Path(node['task']['outputs'][0]);manifest_path=out/'manifest.json';manifest=json.loads(manifest_path.read_bytes());identity=manifest['bound']['identity'];assert identity['scheduler_identity']==node['identity'] and identity['task']==task and identity['activation_sha256']==ACTIVATION_SHA
 for directory,refs in identity['references'].items():
  verify(Path(directory)/'manifest.json',refs['manifest_sha256']);verify(BASE/'state/attempts'/Path(directory).name/'check-001/receipt.json',refs['receipt_sha256'])
 count=0
 for unit,meta in manifest['units'].items():
  d=out/'units'/unit;commit=d/'COMMIT.json';payload=d/'payload.json';verify(commit,meta['commit_sha256']);cm=json.loads(commit.read_bytes());assert cm=={k:v for k,v in meta.items() if k!='commit_sha256'} and cm['unit']==unit and cm['identity']==identity
  verify(payload,cm['payload_sha256'],cm['payload_bytes']);values=json.loads(payload.read_bytes());assert isinstance(values,list);count+=len(values)
 assert count==expected
 return dict(task=task,bucket=bucket,keys=expected,independent_numeric_or_state_cases=sample_count,receipt=dict(path=str(path),sha256=hashlib.sha256(path.read_bytes()).hexdigest()),manifest=dict(path=str(manifest_path),sha256=hashlib.sha256(manifest_path.read_bytes()).hexdigest()),native=exits,all_keys_independent_arithmetic=False,effects=False)

def main():
 _,_,nodes,_=load_plan(GOAL/'beta126_preparation/config.json',GOAL/'beta126_preparation/policy.json')
 global ACTIVATION,ACTIVATION_SHA
 activation=json.loads((BASE/'activation.json').read_bytes());ACTIVATION=activation;ACTIVATION_SHA=hashlib.sha256((BASE/'activation.json').read_bytes()).hexdigest();ref=activation['scope'];scope=json.loads(verify(ref['path'],ref['sha256'],ref['bytes']).read_bytes());assert len(scope['target_counts'])==64 and sum(sum(v.values()) for v in scope['target_counts'].values())==489677
 owner=json.loads((GOAL/'beta126_preparation/NATIVE_LAUNCH.json').read_bytes());root=HERE/'targets';root.mkdir(exist_ok=True)
 while True:
  with sqlite3.connect((BASE/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
   db.row_factory=sqlite3.Row;rows={r['id']:dict(r) for r in db.execute('select id,state,identity,result_identity from tasks')}
  records=[]
  for bucket in range(64):
   task=f'beta.bucket.{bucket:02d}';row=rows[task]
   if row['state']!='passed':continue
   p=root/f'{bucket:02d}.json'
   if p.exists():
    record=json.loads(p.read_bytes());assert record['receipt']['sha256']==hashlib.sha256(Path(record['receipt']['path']).read_bytes()).hexdigest()
   else:
    record=one(task,nodes[task],scope,row)
    if bucket==scope['representative']['target_bucket']:
     rep='beta.representative-target';assert rows[rep]['state']=='passed'
     reserved=ACTIVATION['tasks'][rep];regular=ACTIVATION['tasks'][task]
     assert not set(reserved['months'])&set(regular['months']) and set(reserved['months'])|set(regular['months'])==set(scope['target_counts'][str(bucket)])
     representative=one(rep,nodes[rep],scope,rows[rep]);assert representative['keys']==34
     record['disjoint_components']=[dict(task=task,keys=record['keys'],months=regular['months']),dict(task=rep,keys=representative['keys'],months=reserved['months'])]
     record['representative']=representative;record['keys']+=representative['keys'];record['independent_numeric_or_state_cases']+=representative['independent_numeric_or_state_cases']
     assert record['keys']==sum(scope['target_counts'][str(bucket)].values())
    with p.open('x') as f:json.dump(record,f,ensure_ascii=False,indent=2)
   records.append(record)
  result=dict(status='ROOT_BETA_TARGET_READBACK_PARTIAL',buckets=len(records),total_buckets=64,keys=sum(r['keys'] for r in records),planned_keys=489677,sample_cases=sum(r['independent_numeric_or_state_cases'] for r in records),market_tasks_excluded=True,records=records,formal_posted=False,effects=False)
  (HERE/'PROGRESS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))
  if len(records)==64:
   assert result['keys']==489677;result['status']='ROOT_FULL_BETA_TARGET_AXIS_READBACK_PASSED_NOT_FORMALLY_POSTED';(HERE/'COMPLETE.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));return
  actual=process_identity(owner['pid']);assert actual is None or actual==tuple(owner['identity']),'BETA_OWNER_PID_REUSED'
  if actual is None:(HERE/'TERMINAL_INCOMPLETE.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));return
  time.sleep(30)
if __name__=='__main__':main()

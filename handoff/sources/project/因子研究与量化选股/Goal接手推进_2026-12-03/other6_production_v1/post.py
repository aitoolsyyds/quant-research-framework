from pathlib import Path
from types import FunctionType
import json,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03';source=PIPE/'validation/month61_annual_posting_v2/post.py'
spec=importlib.util.spec_from_file_location('_other6_shared_three_file_transaction',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);S=m.shared;L=m.L
record_path=HERE/'ROOT_ACCEPTANCE.json';raw=record_path.read_bytes();record=json.loads(raw);evidence=dict(path=str(record_path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest());axis='OTHER39_daily6_formal_axis_current';event='OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1';scope='other39-daily6.44.2010'
def changes(ctl,state,records):
 progress=json.loads(state['raw'][L.PROGRESS]);rows=[json.loads(line) for line in state['raw'][L.EVENTS].splitlines()];prior=[e for e in rows if e.get('event')==event and e.get('task_id')==scope]
 if prior:
  assert len(prior)==1 and prior[0]['evidence']==evidence;return [],{}
 assert axis not in progress,'UNRECONCILED_DAILY6_SCOPE'
 progress[axis]=dict(accepted_keys=60912,planned_keys=61582770,percent=100*60912/61582770,accepted_bucket_years=1,planned_bucket_years=1024,accepted_full_historical_definitions=0,source_definitions=6,scope='Real full2010bucket44 only; full structure plus72 predeclared samples; not all-key arithmetic or full history',receipt=str(record_path),effects=False)
 new=dict(event=event,at=L.now(),task_id=scope,slots=[scope],keys=60912,samples=72,evidence=evidence,effects=False)
 after=state['raw']|{L.PROGRESS:L.wire(progress),L.EVENTS:state['raw'][L.EVENTS]+(json.dumps(new,ensure_ascii=False,sort_keys=True)+'\n').encode()};assert after[L.INDEX]==state['raw'][L.INDEX];return [scope],after

def main():
 ready=json.loads((HERE/'outputs/real_first/RESULT_READY.json').read_bytes());assert len(ready['partitions'])==44 and sum(x['keys'] for x in ready['partitions'])==60912
 for item in ready['partitions']:
  ref=item['pin'];raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
 for ref in record['native'].values():
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'];e=json.loads(raw);assert e['native_exit']==e['supervisor_exit']==0 and e['reason'] is None
 with L.writer(S.WORK):
  L.recover(S.CTL,S.WORK);before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[])
  if added:assert changes(S.CTL,{'raw':after},[])==([],{})
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes});posted=tx(S.CTL,S.WORK,before,[],before_replace=lambda _:None);final=S.snapshot(S.CTL);assert final['raw'][L.INDEX]==before['raw'][L.INDEX];metric=json.loads(final['raw'][L.PROGRESS])[axis];assert metric['accepted_keys']==60912
 (HERE/'POSTED.json').write_text(json.dumps(dict(added=posted,progress=metric,fiscal_index_unchanged=True,all44_partition_pins_verified=True,effects=False),ensure_ascii=False,indent=2));print(json.dumps(dict(added=posted,keys=60912,samples=72,effects=False)))
if __name__=='__main__':main()

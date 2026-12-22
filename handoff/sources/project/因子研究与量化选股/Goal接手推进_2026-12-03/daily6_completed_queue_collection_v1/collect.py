import json,hashlib,datetime
from pathlib import Path
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;CTL=BASE.parent/'中控/新中控接手_2026-12-01'
def checked(ref):
 p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],str(p);return json.loads(raw)
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 events=[json.loads(x) for x in (CTL/'验收记录.jsonl').read_text().splitlines()];rows=[]
 for name,count in [('other6_special_legacy_execution_queue_v1',28),('other6_bucket08_execution_queue_v1',15)]:
  folder=BASE/name;terminal=json.loads((folder/'TERMINAL.json').read_text());progress=json.loads((folder/'PROGRESS.json').read_text());assert len(progress)==count==terminal['jobs'];assert sum(x['keys'] for x in progress)==terminal['keys']
  for row in progress:
   accept=checked(row['acceptance']);post=checked(row['post']);assert accept['task_id']==row['task'] and accept['keys']==row['keys'] and accept['samples']==72
   for phase in ('compute','check'):
    proof=checked(accept['native'][phase]);assert proof['native_exit']==0 and proof['supervisor_exit']==0
    for ref in proof['proofs'].values():checked(ref)
   checked(accept['receipt']);assert post['fiscal_index_unchanged'] and post['all_partition_pins_verified']
   hits=[e for e in events if e.get('event')=='OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1' and e.get('task_id')==row['task']];assert len(hits)==1;assert hits[0]['keys']==row['keys'] and hits[0]['evidence']==row['acceptance']
   rows.append(row)
 assert len({r['task'] for r in rows})==43
 result=dict(status='43_COMPLETED_BUCKETYEAR_NATIVE_ACCEPTANCE_AND_UNIQUE_FORMAL_EVENTS_READ_BACK',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),jobs=43,keys=sum(r['keys'] for r in rows),prespecified_cases=sum(r['samples'] for r in rows),rows=rows,recalculation=False,all_keys_independent_arithmetic=False,full_daily6_history_complete=False,efficacy_authorized=False,effects=False)
 (HERE/'FINAL_READBACK.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k!='rows'},ensure_ascii=False))
if __name__=='__main__':main()

"""Read-only payload integrity and state/clock sample readback; no arithmetic recomputation."""
from pathlib import Path
from collections import Counter
import json,gzip,hashlib,datetime
HERE=Path(__file__).resolve().parent
PIPE=HERE.parent/'本地自动流水线_2026-12-03/history2_rolling_batches_v1'
inv=json.loads((HERE/'history2_completed_native_inventory.json').read_bytes())
records=[]
def load(path,ref):
 b=path.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],str(path)
 return json.loads(gzip.decompress(b))
for batch in inv['batches']:
 root=PIPE/'runs'/batch['batch']/'calculation'
 c=json.loads((root/'COMPUTE_COMMIT.json').read_bytes());e=json.loads((root/'EXPECTED_READY.json').read_bytes());report=json.loads((root/'COMPARISON_READY.json').read_bytes())
 assert hashlib.sha256((root/'COMPARISON_READY.json').read_bytes()).hexdigest()==batch['comparison_sha256']
 for month in batch['months']:
  rows=load(root/'compute'/f'{month}.rows.json.gz',c['members'][month]['rows'])['rows']
  audit=load(root/'compute'/f'{month}.audit.json.gz',c['members'][month]['audit'])
  expected=load(root/'expected'/f'{month}.json.gz',e['members'][month])['rows']
  key=lambda r:(r['source_id'],r['security_id'],r['period_id'])
  actual={key(r):r for r in rows};assert len(actual)==len(rows)==report['report'][month]['rows']
  counts=Counter((r['source_id'],r['value_status']) for r in rows)
  assert counts==Counter({(r['source'],r['status']):r['n'] for r in report['report'][month]['states']})
  assert len(expected)==48==report['report'][month]['samples'];assert len({key(r) for r in expected})==48
  for sample in expected:
   r=actual[key(sample)]
   for field in ['value_status','reason','signal_available_at','latest_input_available_at','actual_available_at','actual_published_at']:
    assert r[field]==sample[field],(month,key(r),field)
  for r in rows:
   assert r['period_id']==month
   if r['value_status'] in ('HELD','SOURCE_NULL'): assert r['raw_value'] is None
  records.append(dict(month=month,rows=len(rows),samples=len(expected),finite_compared_by_original_checker=report['report'][month]['finite_compared'],states=[dict(source=k[0],state=k[1],n=v) for k,v in sorted(counts.items())]))
 result=dict(status='PAYLOAD_HASH_FULL_ROW_STATE_AND_PRESPECIFIED_SAMPLE_CLOCK_READBACK',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),months=len(records),keys=sum(r['rows'] for r in records),samples=sum(r['samples'] for r in records),records=records,numerical_recomputation=False,all_finite_independent_arithmetic=False,official_ledger_updated=False)
 (HERE/'history2_payload_readback_progress.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))
(HERE/'history2_payload_readback_complete.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))
print(json.dumps({k:v for k,v in result.items() if k!='records'},ensure_ascii=False))

"""Reconcile every completed History2 month against the frozen full-period task axis."""
from pathlib import Path
import json,hashlib,collections
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PIPE=BASE.parent/'本地自动流水线_2026-12-03'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
plan=PIPE/'history2_full_period_batch_v1/MONTH_NODE_PLAN.json';assert pin(plan)['sha256']=='50340d5142ae8b0ab7a9349442e87d27a1b741e94ebc155b90fa85fcbf25f833';axis=json.loads(plan.read_bytes())['months'];records={}
def add(month,record):
 assert month in axis and month not in records,'DUPLICATE_OR_OUT_OF_SCOPE_MONTH';assert record['keys']==axis[month]['task']['planned_keys'];assert sum(x['n'] for x in record['states'])==record['keys'];records[month]=record
first=PIPE/'history2_checkpoint_runtime_v2/real_201001_v2/check/work_01/report.typed.json';r=json.loads(first.read_bytes());assert r['check_pass'] and r['differences']==[] and r['effect_calls']==0;add('201001',dict(root=str(first.parent.parent.parent),comparison=pin(first),keys=r['rows'],samples=r['sample_rows'],finite_samples=None,states=r['states'],kind='FIRST_TYPED_CHECKPOINT'))
roots=[PIPE/'history2_first_followup_preparation_v1/real_wave_calc_v1']+[d/'calculation' for d in sorted((PIPE/'history2_rolling_batches_v1/runs').iterdir()) if (d/'calculation/COMPARISON_READY.json').exists()]+[BASE/'history2_recovery_201903_201906/calculation']+[d/'calculation' for d in sorted((BASE/'history2_remaining_201907_202512/runs').iterdir()) if (d/'calculation/COMPARISON_READY.json').exists()]
for root in roots:
 p=root/'COMPARISON_READY.json';j=json.loads(p.read_bytes());assert j['status']=='CHECKED' and j['differences']==[] and j['effects'] is False
 for month,r in j['report'].items():
  states=[dict(source=s['source'],state=s.get('state',s.get('status')),n=s['n']) for s in r['states']];assert all(s['state'] in {'FINITE','HELD','SOURCE_NULL'} for s in states);add(month,dict(root=str(root),comparison=pin(p),keys=r['rows'],samples=r['samples'],finite_samples=r['finite_compared'],states=states,kind='BATCH_COMPARISON'))
assert set(records)==set(axis) and len(records)==192;assert sum(x['keys'] for x in records.values())==979354;totals=collections.defaultdict(collections.Counter)
for r in records.values():
 for s in r['states']:totals[s['source']][s['state']]+=s['n']
assert all(sum(c.values())==489677 for c in totals.values()) and len(totals)==2
report=dict(status='ALL192_HISTORY2_MONTH_COMPARISON_METADATA_RECONCILED_NOT_FINAL_ACCEPTANCE',months=192,keys=979354,samples=sum(x['samples'] for x in records.values()),finite_samples_excluding_first_typed=sum(x['finite_samples'] or 0 for x in records.values()),states={k:dict(v) for k,v in totals.items()},frozen_axis=pin(plan),records=records,all_current_payloads_reverified=False,all_native_receipts_reverified=False,formal_ledger_updated=False,full_reference_pool_confirmed=False,efficacy_authorized=False,effects=False)
with (HERE/'INVENTORY.json').open('x') as f:json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
print(json.dumps({k:v for k,v in report.items() if k!='records'},ensure_ascii=False))

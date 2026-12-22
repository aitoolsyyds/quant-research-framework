import json,hashlib,gzip,bisect,datetime
from pathlib import Path
from collections import Counter
import pyarrow as pa
import pyarrow.parquet as pq
r=Path.cwd();n=r/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';c=r/'因子研究与量化选股/中控/新中控接手_2026-12-01';p=n/'D_财报162共享输入首三分片_v90';m=json.loads((p/'delivery_manifest.json').read_text())
for name,pin in m['members'].items():
 b=(p/name).read_bytes();assert len(b)==pin['bytes'] and hashlib.sha256(b).hexdigest()==pin['sha256'],name
plan=json.loads((p/'exact_first3_readset.json').read_text());run=json.loads((p/'run_v1/result.json').read_text());logs=[json.loads(x) for x in (p/'run_v1/read_ledger.jsonl').open()]
expected=Counter((v['source']['path'],role,g['rg'],span[0],span[1]) for part in plan['parts'] for role,v in part['roles'].items() for g in v['groups'] for span in g['spans'])
start=Counter((z['path'],z['role'],z['rg'],z['offset'],z['requested_bytes']) for z in logs if z['event']=='PAGE_STARTED');end=Counter((z['path'],z['role'],z['rg'],z['offset'],z['bytes']) for z in logs if z['event']=='PAGE_RETURNED');assert expected==start==end and set(expected.values())=={1} and len(expected)==1134 and sum(k[-1] for k in expected)==16738848
ref=json.loads(gzip.open(run['reference_snapshot']['path'],'rt').read());days=[datetime.date.fromisoformat(z[0]) for z in ref['calendar']];clocks=[z[1] for z in ref['calendar']];assert days==sorted(set(days))
counts=Counter();seen=set();slots=0;unbound=0
for part in run['parts']:
 files=part['files'];f,q,k=[pq.read_table(files[role]['path']) for role in ['facts','quality','keys']];ids=f['parquet_physical_ordinal'].to_pylist();assert ids==q['parquet_physical_ordinal'].to_pylist()==k['parquet_physical_ordinal'].to_pylist() and ids==sorted(set(ids));assert not seen.intersection(ids);seen.update(ids)
 assert all(f.schema.field(col).type==pa.decimal256(76,18) for col in plan['numeric']);assert len(plan['numeric'])==30
 dims=f['dimension'].to_pylist();assert set(dims)<= {'ARY','ARQ'};counts.update(dims)
 ctx=[json.loads(x) for x in gzip.open(files['report_context']['path'],'rt')];assert [z['parquet_physical_ordinal'] for z in ctx]==ids
 for z,fr in zip(ctx,f.select(['date','native_security_id','source_row_group','source_row_offset']).to_pylist()):
  assert z['actual_published_at'] is None and z['actual_available_at'] is None and z['amount_consumer_scale_power10']==0
  assert z['qualification_asserted'] is False and z['report_catalog_complete'] is False
  assert z['source_row_group']==fr['source_row_group'] and z['source_row_offset']==fr['source_row_offset']
  if z['research_assumed_available_at'] is not None:assert z['research_assumed_available_at']==clocks[bisect.bisect_right(days,fr['date'])]
  unbound+=z['direct_evidence_state']!='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY'
 for col in plan['numeric']:
  vals=f[col].to_pylist();assert all(v is None or v.is_finite() for v in vals)
  assert len(q[col])==len(q['domain__'+col])==len(vals);slots+=len(vals)
assert counts=={'ARY':3163,'ARQ':11838} and len(seen)==15001 and slots==450030
assert run['formula_calls']==run['effect_calls']==0 and run['actual_source_total']==31426208
out=dict(status='PASS_FIRST3_PREPARED_STRUCTURE_ORDINAL_CLOCK_DECIMAL_SCHEMA_AND_READ_LEDGER_ONLY',parts=3,physical_source_rows=55296,retained_rows=15001,dimensions=counts,decimal_quality_slots=slots,prepared_page_ranges=1134,input_bytes=31426208,original_source_reopened=False,independent_original_numeric_cell_comparison=False,qualification_or_complete_catalog_claim=False,effects=False)
(c/'D90共享财报首三分片中控结构限定验收_v1.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps(out))

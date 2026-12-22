from pathlib import Path
from collections import Counter
import json,hashlib
import pyarrow as pa
import pyarrow.parquet as pq
r=Path.cwd();n=r/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';c=r/'因子研究与量化选股/中控/新中控接手_2026-12-01';p=n/'D_财报162共享输入余174分片_v91';m=json.loads((p/'delivery_manifest.json').read_text());checked=0
for name,pin in m['members'].items():
 b=(p/name).read_bytes();assert len(b)==pin['bytes'] and hashlib.sha256(b).hexdigest()==pin['sha256'],name;checked+=1
plan=json.loads((p/'remaining174_exact_readset.json').read_text());index=json.loads((p/'run_v1/combined_177_index.json').read_text());assert len(index['ordered_parts'])==177 and len({z['part_id'] for z in index['ordered_parts']})==177
assert len(plan['parts'])==174 and plan['body_bytes']==963590944 and len(plan['numeric'])==30
logs=[json.loads(z) for z in (p/'run_v1/read_ledger.jsonl').open()]
expected=Counter((v['source']['path'],role,g['rg'],s[0],s[1]) for part in plan['parts'] for role,v in part['roles'].items() for g in v['groups'] for s in g['spans'])
start=Counter((z['path'],z['role'],z['rg'],z['offset'],z['requested_bytes']) for z in logs if z['event']=='PAGE_STARTED');end=Counter((z['path'],z['role'],z['rg'],z['offset'],z['bytes']) for z in logs if z['event']=='PAGE_RETURNED');assert start==end==expected and set(expected.values())=={1} and len(expected)==65394
rows=0;dimensions=Counter();seen=set();slots=0
for part in plan['parts']:
 folder=p/'run_v1/committed'/part['part_id'];commit=json.loads((folder/'part_commit.json').read_text());assert not commit['qualification_asserted'] and not commit['report_catalog_complete']
 fs=commit['files'];f=pq.ParquetFile(fs['facts']['path']);q=pq.ParquetFile(fs['quality']['path']);k=pq.ParquetFile(fs['keys']['path']);ids=f.read(columns=['parquet_physical_ordinal','dimension']);axis=ids['parquet_physical_ordinal'].to_pylist();assert axis==q.read(columns=['parquet_physical_ordinal'])['parquet_physical_ordinal'].to_pylist()==k.read(columns=['parquet_physical_ordinal'])['parquet_physical_ordinal'].to_pylist();assert axis==sorted(set(axis)) and not seen.intersection(axis);seen.update(axis)
 assert all(part['ordinal'][0]<=v<=part['ordinal'][1] for v in axis)
 assert all(f.schema_arrow.field(col).type==pa.decimal256(76,18) and col in q.schema_arrow.names and 'domain__'+col in q.schema_arrow.names for col in plan['numeric'])
 dimensions.update(ids['dimension'].to_pylist());rows+=len(axis);slots+=len(axis)*30
 proof=commit['same_buffer_comparison'];assert proof['retained_rows']==len(axis) and proof['amount_decimal_slots']==len(axis)*30 and proof['compared_persisted_outputs'] is True and proof['original_source_reopen'] is False
assert rows==859070 and slots==25772100 and dimensions=={'ARY':183897,'ARQ':675173}
assert index['retained_total']==874071 and index['total_physical_rows']==3240442 and index['report_catalog_complete'] is False and index['qualification_asserted'] is False
run=json.loads((p/'run_v1/result.json').read_text());assert run['body_bytes']==963590944 and run['prefix_original_page_reopens']==run['original_reference_reopens']==run['source_footer_reopens']==run['formula_calls']==run['labels_effects']==0
out=dict(status='PASS_ALL174_PINS_ORDINAL_DIMENSION_DECIMAL_SCHEMA_READ_LEDGER_AND_SAME_BUFFER_RECEIPTS_ONLY',verified_manifest_members=checked,new_parts=174,combined_parts=177,new_retained_rows=rows,combined_retained_rows=874071,dimensions=dimensions,decimal_slots=slots,once_page_ranges=len(expected),typed_source_bytes=963590944,independent_source_numeric_replay=False,original_source_reopened=False,first3_original_cell_comparison=False,fullPIT_or_catalog_claim=False,effects=False)
(c/'D91共享财报全177接口中控结构限定验收_v1.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps(out))

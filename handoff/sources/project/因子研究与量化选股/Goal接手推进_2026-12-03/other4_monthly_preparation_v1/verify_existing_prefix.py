"""Integrity QA of committed A16 monthly caches; no predictor consumption or recomputation."""
from pathlib import Path
import json,hashlib
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent;A16=HERE.parent.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_市场历史共享输入_v16'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
state=json.loads((A16/'production/state.json').read_bytes());assert state['complete'] and len(state['buckets'])==64;assert pin(A16/'contract.json')['sha256']==state['contract_sha256'];catalog=json.loads((A16/'catalog.json').read_bytes());assert catalog['historical_cutoff']=='2020-12-31';records=[];schema=None
for bucket in range(64):
 item=state['buckets'][str(bucket)];assert item['state']=='COMPLETE';ref=item['monthly'];p=Path(ref['path']);actual=pin(p);assert {k:actual[k] for k in ['path','bytes','sha256']}=={k:ref[k] for k in ['path','bytes','sha256']};f=pq.ParquetFile(p);assert f.metadata.num_rows==ref['rows'];names=f.schema_arrow.names;assert {'month','permaticker','vendor_observed_month_count','vendor_history_origin','vendor_left_censored','last_observed_closeadj','last_observed_closeunadj','monthly_price_index_return_last_observed','monthly_return_status','assumed_available_at'}<=set(names)
 if schema is None:schema=f.schema_arrow
 else:assert f.schema_arrow.equals(schema,check_metadata=False)
 index=names.index('month');bounds=[]
 for group in range(f.num_row_groups):
  stats=f.metadata.row_group(group).column(index).statistics;assert stats is not None and stats.has_min_max;lo,hi=stats.min,stats.max;assert hi<='2020-12';bounds.append([lo,hi])
 records.append(dict(bucket=bucket,monthly=actual,rows=ref['rows'],row_groups=f.num_row_groups,month_bounds=bounds))
assert sum(r['rows'] for r in records)==1723735
report=dict(status='EXISTING_A16_64_MONTHLY_CACHE_PAYLOAD_HASH_AND_FOOTER_QA_VERIFIED_NOT_PREDICTOR_RELEASE',purpose='input_QA_only',buckets=64,rows=1723735,history_cutoff='2020-12-31',source_state=pin(A16/'production/state.json'),source_catalog=pin(A16/'catalog.json'),records=records,monthly_payload_values_recomputed=False,raw_quote_sources_reopened=0,factor_formula_calls=0,predictor_purpose_opened=False,missing_for_full_scope=['2021-2025 monthly endpoints and age count continuation','Source-defined monthly volume windows','Full dated reference proofs and scoped four-source execution adoption'],efficacy_authorized=False,effects=False)
with (HERE/'EXISTING_PREFIX_INTEGRITY.json').open('x') as f:json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
print(json.dumps(dict(buckets=64,rows=1723735,payload_bytes=sum(r['monthly']['bytes'] for r in records),cutoff='2020-12-31',factor_formula_calls=0)))

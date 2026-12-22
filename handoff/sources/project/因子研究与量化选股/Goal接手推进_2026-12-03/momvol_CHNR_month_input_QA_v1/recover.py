from pathlib import Path
import json,hashlib,csv,gzip,math,os
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;G=H.parent;A=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_市场历史共享输入_v16'
def doc(p):return json.loads(Path(p).read_text())
def pin(p):
 p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def checked(r):
 p=Path(r['path']);assert pin(p)=={k:r[k]for k in ['path','bytes','sha256']};return p

def main():
 import pyarrow as pa;pa.set_cpu_count(2);pa.set_io_thread_count(2)
 scope=doc(G/'momvol_own_filter_v2/SCOPE_15.json');ready=doc(checked(scope['source_inputs']['monthly_input_ready']));c=doc(A/'contract.json');state=doc(A/'production/state.json');target=doc(G/'reference_pool_CHNR_qualification_materialized_v4/targets/monthly_bucket15.json');months=target['targets']['119247'];assert len(months)==192 and months[0]=='2010-01'and months[-1]=='2025-12'
 targetpin=pin(G/'reference_pool_CHNR_qualification_materialized_v4/targets/monthly_bucket15.json');(H/'PRESPECIFIED_192.json').write_text(json.dumps(dict(native=119247,months=months,target_source=targetpin,expected_interface='momvol_own_filter_v2/interface.py::oracle_case',before_any_new_fact=True,factor_calls=0),indent=2))
 prefix=pq.read_table(checked(ready['prefix']),filters=[('permaticker','=',119247)],use_threads=False).to_pylist();extension=pq.read_table(checked(ready['monthly_extension']),filters=[('permaticker','=',119247)],use_threads=False).to_pylist();assert len(prefix)==277 and not extension
 src=[];pins=[]
 for ref in state['buckets']['15']['source_parts']:
  p=checked(ref);pins.append(pin(p));src+=pq.read_table(p,filters=[('permaticker','=',119247)],use_threads=False).to_pylist()
 src.sort(key=lambda r:(r['date'],r['source_row_id']));assert len({r['date']for r in src})==len(src)
 by={}
 for r in src:by.setdefault(str(r['date'])[:7],[]).append(r)
 cal=list(csv.DictReader(gzip.open(checked(c['calendar']),'rt')));nxt={r['session_date']:cal[i+1]['close']for i,r in enumerate(cal[:-1])};from datetime import datetime
 counts={};nulls=0
 for count,r in enumerate(prefix,1):
  rr=by[r['month']];first,last=rr[0],rr[-1];assert r['source_observed_month_row']is True and r['source_daily_rows']==len(rr)and r['vendor_observed_month_count']==count and r['vendor_left_censored']is True
  assert r['first_observed_date']==first['date']and r['last_observed_date']==last['date']and r['endpoint_source_row_id']==last['source_row_id']and r['endpoint_typed_bucket_physical_ordinal']==last['typed_bucket_physical_ordinal']and r['endpoint_field_issue_mask']==last['field_issue_mask']
  assert r['last_observed_closeadj']==last['closeadj']and r['last_observed_closeunadj']==last['closeunadj']
  assert r['assumed_available_at']==last['available_at']==datetime.fromisoformat(nxt[str(last['date'])]);mask=last['field_issue_mask'];value=last['closeunadj'];assert r['nominal_price_quality_ready']==(value is not None and math.isfinite(value)and value>0 and mask&832==0)
  counts[str(r['monthly_return_status'])]=counts.get(str(r['monthly_return_status']),0)+1;nulls+=r['monthly_price_index_return_last_observed']is None
 assert set(by)=={r['month']for r in prefix}
 index=doc(G/'momvol_own_filter_v2/UPPER_ORIGINS.json');withopen=checked(index['source_index']);native_rows=[r for r in csv.DictReader(withopen.open())if str(r.get('permaticker',r.get('native_security_id','')))=='119247']
 out=dict(status='PREFIX277_DIRECT_SOURCE_ENDPOINT_AND_CLOCK_MATCH_EXTENSION60_MISSING_NOT_NOOBS',native=119247,source_daily_rows=len(src),prefix_months=277,prefix_first=prefix[0]['month'],prefix_last=prefix[-1]['month'],extension_rows=0,missing_target_months=[m for m in months if m not in by],target_count=192,prefix_target_covered=sum(m in by for m in months),monthly_return_states=counts,source_null_returns_preserved=nulls,namespace='ORIGINAL_A16_PARENT64_NATIVE_IDENTITY_ONLY_NO_EXPLICIT_NAMESPACE_COLUMN; contract-bound ns1, no ticker join; not every bar ordinary/PIT',namespace_contract=c['namespace_identity'],source_pins=pins,inputs={k:ready[k]for k in ['prefix','monthly_extension']},calendar=c['calendar'],age_lower_observed_prefix_min=next(r['vendor_observed_month_count']for r in prefix if r['month']=='2010-01'),age_upper_source_index_rows=native_rows,upper_origin_oldbook_present='119247'in index['origins'],fact_calls=0,factor_calls=0,formal_credit=0,source_or_output_modified=False,remaining='2021-2025 monthly extension must use original existing source materializer narrow119247; no noobs. Exact source-index first-date/namespace union upper contract requires independent binding before upper proof.')
 (H/'AUDIT.json').write_text(json.dumps(out,indent=2,default=str));print(json.dumps({k:v for k,v in out.items()if k not in ['source_pins','missing_target_months','age_upper_source_index_rows','inputs']},default=str))
if __name__=='__main__':main()

from pathlib import Path
import json,hashlib,sys
import pyarrow.parquet as pq
P=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1');H=P/'A_FAM_Beta数学与投影预算_v18';V=P/'A_市场历史共享输入_v16'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(n,d): (H/n).write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
state=json.loads((V/'production/state.json').read_text());out=[]
cols={
'monthly':['permaticker','month','vendor_observed_month_count','vendor_history_origin','vendor_left_censored','last_observed_date','last_observed_closeunadj','nominal_price_quality_ready','monthly_price_index_return_last_observed','monthly_return_status','endpoint_source_row_id','previous_month_endpoint_source_row_id','endpoint_typed_bucket_physical_ordinal','endpoint_field_issue_mask','assumed_available_at'],
'daily':['permaticker','date','price_index_return','return_status','field_issue_mask','assumed_available_at']}
for b in range(64):
 for kind in ['monthly','daily']:
  f=state['buckets'][str(b)][kind];p=Path(f['path']);st=p.stat();assert st.st_size==f['bytes']and st.st_mtime_ns==f['mtime_ns']
  pf=pq.ParquetFile(p);names=pf.schema_arrow.names;inds=[names.index(x) for x in cols[kind]];rgs=[]
  for i in range(pf.num_row_groups):
   g=pf.metadata.row_group(i);rgs.append(dict(row_group=i,rows=g.num_rows,compressed_bytes=sum(g.column(j).total_compressed_size for j in inds),uncompressed_bytes=sum(g.column(j).total_uncompressed_size for j in inds)))
  out.append(dict(kind=kind,bucket=b,existing_checksum=f['sha256'],checksum_evidence=str(V/'production/state.json'),**{k:f[k]for k in ['path','bytes','mtime_ns','rows']},columns=cols[kind],row_groups=rgs))
summ={}
for k in cols:
 z=[x for x in out if x['kind']==k];summ[k]=dict(files=len(z),row_groups=sum(len(x['row_groups'])for x in z),rows=sum(x['rows']for x in z),whole_file_bytes=sum(x['bytes']for x in z),projected_compressed_bytes=sum(g['compressed_bytes']for x in z for g in x['row_groups']),projected_uncompressed_bytes=sum(g['uncompressed_bytes']for x in z for g in x['row_groups']),max_bucket_rows=max(x['rows']for x in z),max_bucket_projected_uncompressed_bytes=max(sum(g['uncompressed_bytes']for g in x['row_groups'])for x in z))
save('projection_footer_plan.json',dict(status='PROPOSED_NOT_AUTHORIZED_PAYLOAD',metadata_only=True,body_reads=0,large_rehashes=0,summary=summ,parts=out))
save('input_bindings.json',dict(pins=[pin(V/n)for n in ['production/state.json','contract.json','delivery_manifest.json','consumer_reader.py','reader.py']]+[pin(P/'A_完整总体与市场余项_v9/source_qcut.py')],large_files_checksum_reused=True))
print(json.dumps(summ,indent=2))

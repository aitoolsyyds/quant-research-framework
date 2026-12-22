from pathlib import Path
import json,struct,hashlib,shutil
import pyarrow as pa,pyarrow.parquet as pq
Q=Path(__file__).resolve().parent;old=json.loads((Q/'fact_quality_projection_budget.json').read_text());budget=json.loads((Q/'metadata_budget_final.json').read_text());used=budget['charged'];CAP=32*1024**2;readset=[];ledger=[];cached_bytes=0
if not(Q/'history').exists():(Q/'history').mkdir()
for n in ['result.json','metadata_budget_final.json','fact_quality_projection_budget.json']:
 p=Q/n;out=Q/'history'/('old8MiB_'+n)
 if not out.exists():out.write_bytes(p.read_bytes())
for i,e in enumerate(old['readset']):
 path=Path(e['path']);cache=Q/'footer_cache'/(hashlib.sha256(str(path).encode()).hexdigest()+'.bin')
 if cache.exists():z=cache.read_bytes();cached_bytes+=len(z)
 else:
  with path.open('rb')as f:
   f.seek(-8,2);tail=f.read(8);used+=8;n=struct.unpack('<I',tail[:4])[0]
   if used+n>CAP:raise RuntimeError('REVISED_METADATA_CAP_BEFORE_FOOTER')
   f.seek(-8-n,2);body=f.read(n);used+=len(body)
  z=b'PAR1'+body+tail;cache.write_bytes(z);ledger.append(dict(path=str(path),bytes=n+8,kind='selected_footer_only'))
 pf=pq.ParquetFile(pa.BufferReader(z));cols=e['columns'];missing=set(cols)-set(pf.schema_arrow.names)
 if missing:raise RuntimeError('MISSING_REQUIRED_COLUMN:'+str(missing))
 info=[]
 for g in e['row_groups']:
  rg=pf.metadata.row_group(g);ix=[pf.schema_arrow.get_field_index(f)for f in cols];info.append(dict(row_group=g,rows=rg.num_rows,compressed_bytes=sum(rg.column(n).total_compressed_size for n in ix),uncompressed_bytes=sum(rg.column(n).total_uncompressed_size for n in ix)))
 readset.append(dict(**{k:v for k,v in e.items()if k not in ['projected_compressed_bytes']},footer_cache=str(cache),row_group_plan=info,projected_compressed_bytes=sum(r['compressed_bytes']for r in info)))
 if i%32==0:print('FOOTER',i+1,'of',len(old['readset']),'metadata',used,flush=True)
compressed=sum(e['projected_compressed_bytes']for e in readset);prior=old['key_source_actual_bytes'];result=dict(status='EXACT_FACT_QUALITY_PLAN_WITHIN_BUDGET'if prior+compressed<=256*1024**2 else'PAYLOAD_BUDGET_EXCEEDED_NO_FACT_BODY_READ',readset=readset,fields=old['field_count'],targets=old['targets'],candidate_rows=old['candidate_rows'],projected_fact_quality_compressed_bytes=compressed,prior_key_actual_bytes=prior,cumulative_payload_estimate=prior+compressed,payload_cap=256*1024**2,metadata_charged_with_prior_reserve=used,metadata_cap=CAP,metadata_current_increment=sum(x['bytes']for x in ledger),owned_footer_cache_reused_bytes=cached_bytes,global_scope_revision='Controller technical metadata cumulativecap32MiB, previous8MiB insufficient kept inhistory; no user/platform rejection',free_disk=shutil.disk_usage(Q).free)
(Q/'exact_fact_quality_plan.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(Q/'metadata_footer_increment.json').write_text(json.dumps(dict(ledger=ledger,used=used,cap=CAP),ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='readset'},ensure_ascii=False))

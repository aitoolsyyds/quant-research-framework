"""Committed derived file metadata only; never source731 RG nor output data body."""
from pathlib import Path
import json,hashlib,datetime,collections,os,resource
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;A=H.parent/'A_市场历史共享输入_v16'
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def main():
 statepath=A/'production/state.json';state=json.loads(statepath.read_text());before=pin(statepath);assert state['complete']and state['completed_buckets']==64
 refs=[]
 for bucket,item in state['buckets'].items():
  assert item['state']=='COMPLETE'
  for r in item['source_parts']:refs.append(dict(kind='source_copy',bucket=int(bucket),ref=r))
  for kind in ['daily','monthly']:refs.append(dict(kind=kind,bucket=int(bucket),ref=item[kind]))
 rows=[];groups=collections.defaultdict(collections.Counter);footerbytes=0
 for x in refs:
  p=Path(x['ref']['path']);stat=p.stat();assert stat.st_size==x['ref']['bytes']and stat.st_mtime_ns==x['ref']['mtime_ns']
  f=pq.ParquetFile(p);meta=f.metadata;footerbytes+=meta.serialized_size;schema=f.schema_arrow.names;rg=[]
  for i in range(meta.num_row_groups):
   g=meta.row_group(i);r=dict(RG=i,rows=g.num_rows,columns={})
   for j in range(g.num_columns):
    c=g.column(j);name=c.path_in_schema;v=dict(compressed_bytes=c.total_compressed_size,uncompressed_bytes=c.total_uncompressed_size)
    if name in ['permaticker','date','month','typed_bucket_physical_ordinal','source_row_id']and c.statistics is not None:
     s=c.statistics;v.update(has_min_max=s.has_min_max,null_count=s.null_count,min=s.min if s.has_min_max else None,max=s.max if s.has_min_max else None)
    r['columns'][name]=v
   rg.append(r)
  assert f.metadata.num_rows==x['ref']['rows']
  record=dict(kind=x['kind'],bucket=x['bucket'],path=str(p),bytes=stat.st_size,mtime_ns=stat.st_mtime_ns,accepted_SHA_in_mutable_state=x['ref']['sha256'],rows=meta.num_rows,RGs=rg,schema=schema)
  rows.append(record);groups[x['kind']]['files']+=1;groups[x['kind']]['bytes']+=stat.st_size;groups[x['kind']]['rows']+=meta.num_rows;groups[x['kind']]['RGs']+=meta.num_row_groups
  assert(p.stat().st_size,p.stat().st_mtime_ns)==(stat.st_size,stat.st_mtime_ns)
 assert pin(statepath)==before
 def projected(kind,fields):return sum(c['compressed_bytes']for x in rows if x['kind']==kind for rg in x['RGs']for name,c in rg['columns'].items()if name in fields)
 # Actual statistics pruning count for date/month and3 fixed IDs. No data decoded.
 def overlaps(lo,hi,a,b):return lo is None or hi is None or not(str(hi)<a or str(lo)>b)
 pruning={}
 for kind,datefield,a,b in [('source_copy','date','2020-01-01','2020-12-31'),('daily','date','2020-01-01','2020-12-31'),('monthly','month','2020-01','2020-12')]:
  total=candidates=0;fixed=0;projectedbytes=0
  for x in rows:
   if x['kind']!=kind:continue
   for rg in x['RGs']:
    total+=1;d=rg['columns'][datefield];p=rg['columns']['permaticker'];match=overlaps(d.get('min'),d.get('max'),a,b)
    if match:candidates+=1;projectedbytes+=sum(v['compressed_bytes']for k,v in rg['columns'].items()if k in ['permaticker',datefield,'source_row_id','endpoint_source_row_id','field_issue_mask','endpoint_field_issue_mask'])
    if match and x['bucket']in [107345%64,108317%64,108939%64]and any(p.get('min')is None or p['min']<=pid<=p['max']for pid in [107345,108317,108939]):fixed+=1
  pruning[kind]=dict(total_RGs=total,date2020_candidate_RGs=candidates,unprunable_by_date=candidates==total,fixed3_candidate_RGs=fixed,selected_keymask_date_candidate_compressedbytes=projectedbytes)
 result=dict(status='PROVISIONAL_DERIVED_FOOTERS_ONLY_WAIT_FINAL_READY_AND_ROOT_DISPATCH',at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),state_binding=before,committed_files=len(rows),groups={k:dict(v)for k,v in groups.items()},footer_opens=len(rows),serialized_footer_bytes=footerbytes,RG_body_reads=0,original_source_opens=0,output_payload_hashes=0,files=rows,projected_compressed_bytes=dict(source_full_keys=projected('source_copy',['permaticker','date','source_row_id','typed_bucket_physical_ordinal']),daily_full_keys=projected('daily',['permaticker','date','source_row_id','typed_bucket_physical_ordinal']),monthly_all_columns=projected('monthly',set(rows[-1]['schema'])),monthly_keys_age_flags=projected('monthly',['permaticker','month','vendor_observed_month_count','vendor_history_origin','vendor_left_censored','source_daily_rows','endpoint_source_row_id','endpoint_typed_bucket_physical_ordinal'])),pruning=pruning,PID=os.getpid(),RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 save('footer_inventory.json',result);print(json.dumps({k:v for k,v in result.items()if k in ['status','committed_files','groups','footer_opens','serialized_footer_bytes','projected_compressed_bytes','pruning','RG_body_reads','original_source_opens','RSS_bytes']},ensure_ascii=False),flush=True)
if __name__=='__main__':main()

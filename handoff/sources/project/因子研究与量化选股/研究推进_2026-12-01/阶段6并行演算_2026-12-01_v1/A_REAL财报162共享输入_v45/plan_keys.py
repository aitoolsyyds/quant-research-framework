from pathlib import Path
import json,struct,hashlib,shutil
import pyarrow as pa,pyarrow.parquet as pq
Q=Path(__file__).resolve().parent;P=Q.parent;S=P.parent/'阶段5顺序数据验收';G=S/'全局公共清洗有界扩展_v2/production';CAP=8*1024**2
old=json.loads((Q/'footer_initial.json').read_text());ledger=old['ledger'];used=old['charged_bytes']+1024**2 # reserve2MiB for initial interactive control reads, not measured0.
def meta(p):
 global used
 p=Path(p);n=p.stat().st_size
 if used+n>CAP:raise RuntimeError('METADATA_CAP')
 b=p.read_bytes();used+=len(b);ledger.append(dict(path=str(p),kind='control',bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return json.loads(b)
def foot(p):
 global used
 with Path(p).open('rb')as f:
  f.seek(-8,2);tail=f.read(8);used+=8;n=struct.unpack('<I',tail[:4])[0]
  if tail[4:]!=b'PAR1'or used+n>CAP:raise RuntimeError('FOOTER_CAP_BEFORE_READ')
  f.seek(-8-n,2);b=f.read(n);used+=len(b)
 ledger.append(dict(path=str(p),kind='footer',bytes=n+8));(Q/'footer_cache').mkdir(exist_ok=True);cache=Q/'footer_cache'/(hashlib.sha256(str(p).encode()).hexdigest()+'.bin');cache.write_bytes(b'PAR1'+b+tail)
 return pq.ParquetFile(pa.BufferReader(b'PAR1'+b+tail)),str(cache)
s=meta(G/'state.json');spec=meta(G/'spec.json');qc=meta(G/s['global_key_qc']['path']);assert s['status']=='COMPLETE';targets={'IVF':107345,'RZLT':108317,'CRTD':108939,'AAPL':199059,'KHC':165518};plans=[]
for part in s['committed_parts']:
 r=part['keys'];path=(G/r['path']).resolve();st=path.stat();assert(st.st_size,st.st_mtime_ns)==(r['bytes'],r['mtime_ns']);pf,cache=foot(path);cols=['parquet_physical_ordinal','k0','k1','k2','k3'];ix=[pf.schema_arrow.get_field_index(n)for n in cols];rgs=[]
 for n in range(pf.num_row_groups):
  rg=pf.metadata.row_group(n);ts=rg.column(pf.schema_arrow.get_field_index('k0')).statistics
  if ts and ts.has_min_max and not any(ts.min<=t<=ts.max for t in targets):continue
  rgs.append(dict(row_group=n,rows=rg.num_rows,compressed_bytes=sum(rg.column(i).total_compressed_size for i in ix)))
 if rgs:plans.append(dict(part_id=part['part_id'],path=str(path),reference=r,footer_cache=cache,columns=cols,row_groups=rgs))
assert sum(g['compressed_bytes']for p in plans for g in p['row_groups'])<128*1024**2
plan=dict(status='EXACT_NARROW_KEY_PAYLOAD_READ_PLAN',targets=targets,asof_max='2021-01-04T21:00:00+00:00',dimensions=['ARY','ARQ'],parts=plans,key_compressed_bytes=sum(g['compressed_bytes']for p in plans for g in p['row_groups']),physical_rows=sum(g['rows']for p in plans for g in p['row_groups']),metadata_cap=CAP,metadata_charged_with_reserve=used,payload_global_cap=256*1024**2,reference_G5_state_sha256=hashlib.sha256((G/'state.json').read_bytes()).hexdigest(),global_key_QC=qc,free_disk=shutil.disk_usage(Q).free,forbidden_columns=['raw_payload_encoded','raw_key_encoded','source numeric fields'],key_stage_is_once_shared_control_projection_not_factor=True)
if plan['free_disk']<2*1024**3:raise RuntimeError('DISK_BEFORE_PAYLOAD')
(Q/'key_read_plan.json').write_text(json.dumps(plan,ensure_ascii=False,indent=2)+'\n');(Q/'metadata_read_ledger.json').write_text(json.dumps(dict(used=used,reserve=2*1024**2,cap=CAP,ledger=ledger),ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in plan.items()if k not in ['parts','global_key_QC']},ensure_ascii=False))

"""No A reads. Memory audit of largest buffers + actual retained benchmark structures."""
from pathlib import Path
import json,hashlib,tracemalloc,resource,os,gc
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;
if(H/'active_memory_audit.json').exists():raise RuntimeError('COMPLETE_NO_REPLAY')
l=json.loads((H/'read_ledger.json').read_text());records=l['files'];refs=[(p,r)for p,r in records.items()if'/production/source/'in p]
daily=max((r for p,r in records.items()if'/production/daily/'in p),key=lambda r:r['bytes']);monthly=max((r for p,r in records.items()if'/production/monthly/'in p),key=lambda r:r['bytes']);expected=sum(r['bytes']for p,r in refs)+daily['bytes']+monthly['bytes']+(H/'monthly_complete.json').stat().st_size
assert l['actual_payload_bytes']+expected<=201326592
tracemalloc.start();arrow_peak=0;maxbuf=0;io=0;source={};extra={};IDS={107345,108317,108939}
origins=json.loads((H/'monthly_complete.json').read_text())['origins'];io+=(H/'monthly_complete.json').stat().st_size
for p,r in refs:
 data=Path(r['checkpoint']).read_bytes();io+=len(data);maxbuf=max(maxbuf,len(data));assert hashlib.sha256(data).hexdigest()==r['sha256'];pf=pq.ParquetFile(pa.BufferReader(data))
 for batch in pf.iter_batches(batch_size=4096,use_threads=False):
  arrow_peak=max(arrow_peak,pa.total_allocated_bytes())
  for row in batch.to_pylist():
   pid=row['permaticker'];day=str(row['date'])
   if pid in IDS:source[pid,day]=row
   if'/bucket_17/'in p and day.startswith('2020-'):extra[pid,day]=row
 del data,pf;gc.collect()
for r in [daily,monthly]:
 data=Path(r['checkpoint']).read_bytes();io+=len(data);maxbuf=max(maxbuf,len(data));pf=pq.ParquetFile(pa.BufferReader(data))
 for batch in pf.iter_batches(batch_size=4096,use_threads=False):
  rr=batch.to_pylist();arrow_peak=max(arrow_peak,pa.total_allocated_bytes());assert len(rr)<=4096
 del data,pf,rr;gc.collect()
py_peak=tracemalloc.get_traced_memory()[1];bound=py_peak+arrow_peak+maxbuf;rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
assert bound<=134217728 and rss<=536870912 and io==expected
out=dict(status='PASS_C_CHECKPOINT_MEMORY_AUDIT_NO_NUMERICAL_REPLAY',PID=os.getpid(),C_checkpoint_read_bytes=io,A_payload_reads=0,total_tracked_QA_payload_plus_C_memory_IO=l['actual_payload_bytes']+io,cap=201326592,python_tracemalloc_peak=py_peak,arrow_peak=arrow_peak,max_bytebuffer=maxbuf,conservative_active_bound=bound,active_limit=134217728,RSS_bytes=rss,retained_fixed3=len(source),retained_extra2020=len(extra),scope='same actual retaineddata types pluslargestdaily/monthlybuffers, Python/Arrow/maxbuffer sum deliberately doublecountsPython bytebuffer; numericalreturnchecks notrerun')
(H/'active_memory_audit.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out),flush=True)

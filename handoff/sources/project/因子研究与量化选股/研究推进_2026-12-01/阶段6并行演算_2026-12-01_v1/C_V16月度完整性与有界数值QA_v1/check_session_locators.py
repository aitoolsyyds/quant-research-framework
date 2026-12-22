"""C checkpoint narrow3RG read only, strict remaining192MiB counted dataIO."""
from pathlib import Path
import json,io,csv,gzip,datetime,resource,os
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;
if(H/'session_locator_result.json').exists():raise RuntimeError('COMPLETE_NO_REPLAY')
P=H.parent;B=H.parents[2];ledger=json.loads((H/'read_ledger.json').read_text());memory=json.loads((H/'active_memory_audit.json').read_text());inventory=json.loads((P/'C_市场历史共享输入QA元数据方案_v1/footer_inventory.json').read_text());IDS={107345,108317,108939};spent=0;start=memory['total_tracked_QA_payload_plus_C_memory_IO'];cap=201326592
with gzip.open(B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz','rt')as f:calendar=[r['session_date']for r in csv.DictReader(f)]
index={d:i for i,d in enumerate(calendar)}
class Counted(io.RawIOBase):
 def __init__(self,p):self.f=p.open('rb');self.count=0
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,o,w=0):return self.f.seek(o,w)
 def read(self,n=-1):
  global spent
  if n<0:n=self.f.seek(0,2)-self.f.tell()
  if start+spent+n>cap:raise RuntimeError('COUNTED_REMAINING_IO_CAP')
  data=self.f.read(n);spent+=len(data);self.count+=len(data);return data
 def readinto(self,b):data=self.read(len(b));b[:len(data)]=data;return len(data)
 def close(self):self.f.close();super().close()
checks=0;prev={};readlog=[]
for f in inventory['files']:
 if f['kind']!='daily'or f['bucket']not in [p%64 for p in IDS]:continue
 rgs=[g['RG']for g in f['RGs']if any(g['columns']['permaticker']['min']<=p<=g['columns']['permaticker']['max']for p in IDS)]
 cp=Path(ledger['files'][f['path']]['checkpoint']);stream=Counted(cp);handle=pa.PythonFile(stream,mode='r');pf=pq.ParquetFile(handle,pre_buffer=False)
 for batch in pf.iter_batches(batch_size=4096,row_groups=rgs,columns=['permaticker','date','session_ordinal','typed_bucket_physical_ordinal','previous_typed_bucket_physical_ordinal'],use_threads=False):
  for r in batch.to_pylist():
   p=r['permaticker']
   if p not in IDS:continue
   assert r['session_ordinal']==index[str(r['date'])]
   if p not in prev:assert r['previous_typed_bucket_physical_ordinal']is None
   else:assert r['previous_typed_bucket_physical_ordinal']==prev[p]
   prev[p]=r['typed_bucket_physical_ordinal'];checks+=1
 pf.close();handle.close();readlog.append(dict(checkpoint=str(cp),bytes=stream.count,RGs=rgs))
assert checks==1766
out=dict(status='PASS_FIXED3_SESSION_AND_PREVIOUS_TYPED_LOCATOR',checks=checks,extra_C_checkpoint_bytes=spent,total_tracked_data_IO=start+spent,cap=cap,reads=readlog,A_reopens=0,source_original_reads=0,PID=os.getpid(),RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,evidence_chain='allcurrenttypedlocators already matched rawsource in firstpass; previouspointer equality now chained to those verified currentlocators, not assumedarithmeticminus1')
(H/'session_locator_result.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out),flush=True)

"""One committed narrow-key pass; keeps checkpoint, no original data read."""
from pathlib import Path
import json,io,os,time,resource,hashlib
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from quality_policy import fixture_checks
Q=Path(__file__).resolve().parent;CAP=256*1024**2
class Budget:
 def __init__(self):self.used=0;self.reads=[]
class Counted(io.RawIOBase):
 def __init__(self,path,budget):self.path=str(path);self.f=open(path,'rb',buffering=0);self.b=budget
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,offset,whence=0):return self.f.seek(offset,whence)
 def read(self,n=-1):
  start=self.tell();n=os.fstat(self.f.fileno()).st_size-start if n<0 else n
  if self.b.used+n>CAP:raise RuntimeError('SHARED_PAYLOAD_CAP_BEFORE_READ')
  z=self.f.read(n);self.b.used+=len(z);self.b.reads.append(dict(path=self.path,offset=start,bytes=len(z)));return z
 def readinto(self,b):
  z=self.read(len(b));b[:len(z)]=z;return len(z)
 def close(self):
  if hasattr(self,'f')and not self.f.closed:self.f.close()
  super().close()
def main():
 plan=json.loads((Q/'key_read_plan.json').read_text());assert not(Q/'key_result.json').exists(),'DO_NOT_REPLAY_KEYS';(Q/'quality_fixture_checks.json').write_text(json.dumps(fixture_checks())+'\n');pa.set_cpu_count(2);pa.set_io_thread_count(2);budget=Budget();selected=[];checkpoint=[];beg=time.monotonic();print('KEY_START',os.getpid(),flush=True)
 try:
  for index,part in enumerate(plan['parts']):
   path=Path(part['path']);s=path.stat();assert(s.st_size,s.st_mtime_ns)==(part['reference']['bytes'],part['reference']['mtime_ns']);meta=pq.ParquetFile(pa.BufferReader(Path(part['footer_cache']).read_bytes())).metadata
   with Counted(path,budget)as raw:
    pf=pq.ParquetFile(pa.PythonFile(raw,mode='r'),metadata=meta,pre_buffer=False)
    for rg in part['row_groups']:
     t=pf.read_row_group(rg['row_group'],columns=part['columns'],use_threads=False);mask=pc.is_in(t['k0'],value_set=pa.array(list(plan['targets'])));t=t.filter(mask)
     for row in t.to_pylist():
      if row['k1']not in ['ARY','ARQ',None]:continue
      if row['k2']is not None and row['k2']>'2021-01-04':continue
      selected.append(dict(part_id=part['part_id'],row_group=rg['row_group'],requested_native_id=plan['targets'][row['k0']],**row))
   checkpoint.append(dict(part_id=part['part_id'],row_groups=[r['row_group']for r in part['row_groups']],cumulative_bytes=budget.used,selected_rows=len(selected)))
   (Q/'key_checkpoint.json').write_text(json.dumps(checkpoint,ensure_ascii=False)+'\n')
   if index%16==0:print('KEY_PART',index+1,'of',len(plan['parts']),'bytes',budget.used,'selected',len(selected),flush=True)
  assert len({r['parquet_physical_ordinal']for r in selected})==len(selected)
  pq.write_table(pa.Table.from_pylist(selected),Q/'selected_key_locators.parquet',compression='zstd');result=dict(status='COMPLETE_NARROW_KEY_LOCATOR',PID=os.getpid(),selected_rows=len(selected),part_count=len({r['part_id']for r in selected}),rg_count=len({(r['part_id'],r['row_group'])for r in selected}),target_counts={t:sum(r['k0']==t for r in selected)for t in plan['targets']},actual_bytes=budget.used,read_operations=budget.reads,seconds=time.monotonic()-beg,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,source_raw_reads=0,source_factor_runs=0)
  (Q/'key_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='read_operations'},ensure_ascii=False),flush=True)
 except BaseException:
  (Q/'key_failure_io.json').write_text(json.dumps(dict(actual_bytes=budget.used,reads=budget.reads,checkpoint=checkpoint),ensure_ascii=False,indent=2)+'\n');raise
if __name__=='__main__':main()

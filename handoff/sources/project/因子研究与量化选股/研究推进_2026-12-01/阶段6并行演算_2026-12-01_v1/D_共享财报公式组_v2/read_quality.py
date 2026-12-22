"""Exactly authorized12 field-quality groups. No source fact body read."""
import ast,hashlib,io,json,os,resource,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
pa.set_cpu_count(2);pa.set_io_thread_count(2)
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent
AUTH=BOARD/'中控/新中控接手_2026-12-01/财报年度12记录字段质量有界读取授权_v1.json'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
auth=json.loads(AUTH.read_text());assert sha(P/'field_quality_read_plan.json')==auth['plan']['sha256'];plan=json.loads((P/'field_quality_read_plan.json').read_text());budget=auth['budgets']
if(P/'quality12.parquet').exists():raise FileExistsError('preserveexistingqualityread; no automatic replay')
counters={'bytes_read':0,'physical_quality_rows':0,'files':0,'RGs':0,'selected_rows':0,'max_RSS_bytes':0};chunks=[]
class Counted(io.RawIOBase):
 def __init__(self,path):self.f=open(path,'rb',buffering=0)
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,o,w=0):return self.f.seek(o,w)
 def read(self,n=-1):
  if n<0 or counters['bytes_read']+n>budget['file_read_bytes']:raise MemoryError('boundedreadpregate')
  b=self.f.read(n);counters['bytes_read']+=len(b);return b
 def readinto(self,b):v=self.read(len(b));b[:len(v)]=v;return len(v)
 def close(self):
  if not self.closed:self.f.close()
  super().close()
for g in plan['groups']:
 b=g['binding'];path=Path(b['path']);assert(path.stat().st_size,path.stat().st_mtime_ns)==(b['bytes'],b['mtime_ns'])
 with Counted(path)as stream:
  with pq.ParquetFile(pa.PythonFile(stream,mode='r'))as f:
   for selectedrg in g['row_groups']:
    batch=f.read_row_group(selectedrg['RG'],columns=plan['columns'],use_threads=False);counters['physical_quality_rows']+=len(batch);counters['RGs']+=1
    keep=batch.filter(pc.is_in(batch['parquet_physical_ordinal'],value_set=pa.array(g['ordinals'],type=pa.int64())));chunks.append(keep);counters['selected_rows']+=len(keep)
  counters['files']+=1
 peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;peak=peak if sys.platform=='darwin'else peak*1024;counters['max_RSS_bytes']=max(counters['max_RSS_bytes'],peak)
 assert counters['bytes_read']<=budget['file_read_bytes']and counters['physical_quality_rows']<=budget['quality_physical_rows']and counters['selected_rows']<=12 and peak<=budget['RSS_bytes']
quality=pa.concat_tables(chunks).sort_by('parquet_physical_ordinal');assert len(quality)==12 and len(set(quality['parquet_physical_ordinal'].to_pylist()))==12;pq.write_table(quality,P/'quality12.parquet')
kernel=RUN/'阶段5顺序数据验收/全局公共清洗实现_v1/kernel.py';tree=ast.parse(kernel.read_text());codes=next(ast.literal_eval(n.value)for n in tree.body if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='CODES'for t in n.targets));assert codes[0]=='VALID'and codes[4]=='INVALID_NUMERIC'
write('quality_codes.json',{'enum':codes,'domain_bits':{'1':'integral','2':'nonnegative','4':'allowed_codes','8':'range'},'source_kernel_sha256':sha(kernel),'status_enum_not_bitmask':True})
write('quality_read_receipt.json',{'status':'PASS_AUTHORIZED_12QUALITY_ROWS_READY_MAPPING','authorization':{'path':str(AUTH),'sha256':sha(AUTH)},'plan_sha256':auth['plan']['sha256'],'counts':counters,'quality_cache_sha256':sha(P/'quality12.parquet'),'source_fact_body_reads':0,'raw_ZIP_reads':0,'new_numeric_fields_read':0,'no_zeroimputation_orrowmaskblanketdrop':True,'PID':os.getpid(),'Arrow_CPU_threads':pa.cpu_count(),'Arrow_IO_threads':pa.io_thread_count()})
print(json.dumps({'status':'PASS_QUALITY_READ','PID':os.getpid(),**counters}),flush=True)

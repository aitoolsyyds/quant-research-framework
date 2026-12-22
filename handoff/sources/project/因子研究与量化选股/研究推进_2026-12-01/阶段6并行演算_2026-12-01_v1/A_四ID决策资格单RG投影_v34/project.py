from pathlib import Path
import io,json,hashlib,os,time,resource,struct,traceback
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');AUTH=ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01/四ID决策资格有界投影中控授权_v1.json'
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
class Guarded(io.RawIOBase):
 def __init__(self,stream,size,footer_cap,body_cap):self.stream=stream;self.size=size;self.phase='FOOTER';self.caps={'FOOTER':footer_cap,'BODY':body_cap};self.counts={'FOOTER':0,'BODY':0};self.events=[];self.ranges=[]
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.stream.tell()
 def seek(self,n,w=0):return self.stream.seek(n,w)
 def read(self,n=-1):
  start=self.tell();n=self.size-start if n<0 else min(n,self.size-start)
  if self.counts[self.phase]+n>self.caps[self.phase]:raise ValueError('PRE_READ_BYTE_CAP:'+self.phase)
  if self.phase=='BODY' and not any(lo<=start and start+n<=hi for lo,hi in self.ranges):raise ValueError('UNAUTHORIZED_BODY_RANGE:'+str((start,n)))
  b=self.stream.read(n);self.counts[self.phase]+=len(b);self.events.append(dict(phase=self.phase,offset=start,requested=n,actual=len(b)));return b
 def readinto(self,b):s=self.read(len(b));b[:len(s)]=s;return len(s)
 def close(self):
  # Source handle lifecycle belongs to caller. No reopening.
  super().close()
def footer(reader):
 reader.seek(0);assert reader.read(4)==b'PAR1','HEADER_MAGIC'
 reader.seek(-8,2);tail=reader.read(8);assert tail[-4:]==b'PAR1','FOOTER_MAGIC';length=struct.unpack('<I',tail[:4])[0]
 if length+reader.counts['FOOTER']>reader.caps['FOOTER']:raise ValueError('FOOTER_LENGTH_EXCEEDS_CAP_BEFORE_METADATA_READ')
 reader.seek(reader.size-8-length);b=reader.read(length)
 return pq.read_metadata(pa.BufferReader(b'PAR1'+b+tail)),dict(metadata_bytes=length,physical_footer_read=reader.counts['FOOTER'])
def proof(md,rg,columns,period,expectedrows,bodycap):
 assert 0<=rg<md.num_row_groups,'RG_OUTSIDE_FILE';g=md.row_group(rg);assert g.num_rows==expectedrows,'RG_ROWS_NOT_EXPECTED'
 names=md.schema.to_arrow_schema().names;assert set(columns)<=set(names),'MISSING_COLUMN'
 stat=g.column(names.index('period_id')).statistics;assert stat and stat.has_min_max and str(stat.min)==str(stat.max)==period,'PERIOD_NOT_PROVEN_BY_STATS'
 chunks=[]
 for col in columns:
  c=g.column(names.index(col));start=min(x for x in [c.data_page_offset,c.dictionary_page_offset]if x is not None and x>0);end=start+c.total_compressed_size
  chunks.append(dict(column=col,start=start,end=end,compressed_bytes=c.total_compressed_size))
 total=sum(c['compressed_bytes']for c in chunks);assert total<=bodycap,'COMPRESSED_COLUMNS_OVER_CAP'
 ranges=[]
 for c in sorted(chunks,key=lambda c:c['start']):
  if ranges and c['start']<=ranges[-1][1]:ranges[-1]=(ranges[-1][0],max(ranges[-1][1],c['end']))
  else:ranges.append((c['start'],c['end']))
 return dict(row_group=rg,rows=g.num_rows,period_min=stat.min,period_max=stat.max,columns=chunks,total_compressed_bytes=total,allowed_ranges=ranges,schema=str(md.schema.to_arrow_schema()))
def main():
 start=time.monotonic();ab=AUTH.read_bytes();a=json.loads(ab);assert Path(a['output_root'])==H
 if (H/'read_receipt.json').exists() or (H/'failure.json').exists():raise ValueError('NO_SOURCE_REPEAT_ALLOWED_RECOVER_FROM_EXISTING_OUTPUT')
 pa.set_cpu_count(1);pa.set_io_thread_count(1);b=a['budgets'];p=Path(a['source']['path']);before=p.stat();assert before.st_size==a['source']['bytes']
 iface=json.loads(Path(a['frozen_SHA_basis']).read_text());assert iface['data']==a['source'];save('started.json',dict(PID=os.getpid(),command=str(ROOT/'.venv-qlib/bin/python')+' -B '+str(Path(__file__).resolve()),authority_sha256=hashlib.sha256(ab).hexdigest(),source=dict(a['source'],mtime_ns=before.st_mtime_ns,inode=before.st_ino,dev=before.st_dev),frozen_SHA_reused_no_fullhash=True))
 meter=None
 try:
  with p.open('rb') as source:
   meter=Guarded(source,before.st_size,b['footer_metadata_read_cap'],b['selected_column_compressed_read_cap']);md,foot=footer(meter);pr=proof(md,a['row_group_candidate'],a['columns'],a['period_id'],a['expected_RG_rows'],b['selected_column_compressed_read_cap']);save('footer_proof.json',dict(**pr,**foot,source_num_row_groups=md.num_row_groups,data_started=False));print(json.dumps(dict(stage='FOOTER_PROVEN',physical_footer_bytes=meter.counts['FOOTER'],selected_compressed_bytes=pr['total_compressed_bytes'],rows=pr['rows'])),flush=True)
   meter.phase='BODY';meter.ranges=pr['allowed_ranges'];f=pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md,pre_buffer=False);t=f.read_row_group(a['row_group_candidate'],columns=a['columns'],use_threads=False);assert len(t)==b['physical_rows_cap'] and pc.all(pc.equal(t['period_id'],a['period_id'])).as_py()
   offset=sum(md.row_group(i).num_rows for i in range(a['row_group_candidate']));t=t.append_column('_cache_physical_ordinal',pa.array(range(offset,offset+len(t)),pa.int64())).append_column('_cache_row_group',pa.array([a['row_group_candidate']]*len(t),pa.int32())).append_column('_cache_row_offset',pa.array(range(len(t)),pa.int64()));out=t.filter(pc.is_in(t['security_id'],value_set=pa.array(a['security_ids'])));assert len(out)==len(set(out['security_id'].to_pylist()))==4
   save('four_decision_qualification_rows.json',out.to_pylist());pq.write_table(out,H/'four_decision_qualification_rows.parquet',compression='zstd')
   after=p.stat();assert(before.st_size,before.st_mtime_ns,before.st_ino,before.st_dev)==(after.st_size,after.st_mtime_ns,after.st_ino,after.st_dev)
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;elapsed=time.monotonic()-start;assert rss<=b['RSS_cap']and elapsed<=b['seconds']
  save('read_receipt.json',dict(status='PASS_SINGLE_HANDLE_SINGLE_RG',PID=os.getpid(),actual_exit=0,seconds=elapsed,RSS_bytes=rss,source_opens=1,decoded_RG=[a['row_group_candidate']],physical_rows=len(t),logical_rows=len(out),physical_read_counts=meter.counts,reads=meter.events,whole_source_hash_recomputed=False,source_before_after_stat_equal=True,other_source_bodies=0,factors=0,effects=0));print(json.dumps(dict(stage='COMPLETE',counts=meter.counts,rows=len(out),PID=os.getpid(),exit=0)),flush=True)
 except Exception:
  save('failure.json',dict(traceback=traceback.format_exc(),PID=os.getpid(),read_counts=meter.counts if meter else{},reads=meter.events if meter else[],source_opens=1,no_source_reopen=True));raise
if __name__=='__main__':main()

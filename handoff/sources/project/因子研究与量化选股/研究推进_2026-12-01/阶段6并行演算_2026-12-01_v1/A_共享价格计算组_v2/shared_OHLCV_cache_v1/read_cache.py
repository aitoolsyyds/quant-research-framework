"""Bounded existing G2 projection + unchanged purpose flags. No indicator calculation."""
from pathlib import Path
import io,json,hashlib,importlib.util,types,sys,os,resource,traceback
from datetime import datetime,timezone
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
import pandas as pd,numpy as np,psutil
H=Path(__file__).resolve().parent;BOARD=H.parents[3];S5=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收'
from empty_rg_adapter import repaired_adapter
pa.set_cpu_count(2);pa.set_io_thread_count(2)
AUTH=BOARD/'中控/新中控接手_2026-12-01/共享OHLCV一次有界取数中控授权_v1.json'
REQ=H.parent/'shared_OHLCV_cache_request.json'
CAL=BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
DESC=S5/'G2_既有行情注册适配_v1/source_descriptor.json'
CODE=S5/'G2_既有行情注册适配_v1/legacy_stocks.py'
def load(p):return json.loads(Path(p).read_text())
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
class ScopeLimit(RuntimeError):pass
class Meter:
 def __init__(self,auth):self.auth=auth;self.bytes=0;self.decoded=0;self.events=[];self.scans=[];self.peak_rss=0
 def reserve(self,n):
  if n<0 or self.bytes+n>self.auth['physical_compressed_bytes_cap']:raise ScopeLimit('compressed/filebyte cap before read')
 def charge(self,n,event):self.bytes+=n;self.events.append(event|{'bytes':n});assert self.bytes<=self.auth['physical_compressed_bytes_cap']
 def rows(self,n):
  if self.decoded+n>self.auth['physical_decode_rows_cap']:raise ScopeLimit('physicaldecode cap')
  self.decoded+=n
  self.peak_rss=max(self.peak_rss,psutil.Process().memory_info().rss)
  if self.peak_rss>self.auth['observed_worker_RSS_target_bytes']:raise ScopeLimit('observed RSS target exceeded')
 def report(self):return dict(actual_file_bytes_read=self.bytes,actual_decoded_rows=self.decoded,peak_observed_rss_bytes=self.peak_rss,ru_maxrss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,reads=self.events,scans=self.scans)
def main():
 if(H/'read_started.json').exists():raise ScopeLimit('prior start exists; no blind source rerun')
 authority=load(AUTH);req=load(REQ);assert bind(REQ)['sha256']==authority['request']['sha256'];assert authority['status']=='CONTROLLER_AUTHORIZE_ONCE_SHARED_OHLCV_TYPED_PROJECTION'
 auth={'physical_compressed_bytes_cap':req['physical_file_bytes_cap'],'physical_decode_rows_cap':req['physical_rows_cap'],'observed_worker_RSS_target_bytes':req['RSS_cap']}
 desc=load(DESC);ids=req['fixed_native_IDs'];assert ids==[107345,108317,108939]
 for p in req['source_parts']:
  st=Path(p['path']).stat();assert(st.st_size,st.st_mtime_ns)==(p['bytes'],p['mtime_ns'])
  # Reuse signed archive member hashes, never hash GB input again.
  assert p['sha256'] in Path(p['hash_evidence']).read_text()
 meter=Meter(auth)
 identity_paths={str(Path(desc[k]).resolve()) for k in ['overlay_identity','preunit_candidates']}
 parts={str(Path(p['path']).resolve()):p for p in desc['parts'] if p['kind']=='typed' and p['bucket'] in {i%64 for i in ids}}
 allowed_pf=set(parts)|identity_paths
 hash_refs={str(Path(desc['bindings'][k]['path']).resolve()) for k in ['B_store_manifest','B_bottom_reader','B_overlay_manifest','B_overlay','B_preunit','B_mapping','G2_coverage_receipt','G2_coverage_manifest']}
 # Constructor's small signed identity/binding reads are metered too.
 BasePath=type(Path())
 class BudgetPath(BasePath):
  def read_bytes(self):
   name=str(self.resolve())
   if name not in hash_refs:raise ScopeLimit('unexpected G2 binding-body read '+name)
   n=self.stat().st_size;meter.reserve(n);data=super().read_bytes();meter.charge(len(data),dict(path=name,kind='G2_constructor_full_binding_hash_read',offset=0));return data
 class Counted(io.RawIOBase):
  def __init__(self,path):
   super().__init__();self.path=str(Path(path).resolve());self.f=open(path,'rb',buffering=0);self.size=os.fstat(self.f.fileno()).st_size
  def readable(self):return True
  def seekable(self):return True
  def seek(self,*a):return self.f.seek(*a)
  def tell(self):return self.f.tell()
  def read(self,n=-1):
   pos=self.f.tell();available=max(0,self.size-pos);want=available if n is None or n<0 else min(n,available);meter.reserve(want)
   data=self.f.read(n);meter.charge(len(data),dict(path=self.path,kind='Arrow_read',offset=pos));return data
  def readinto(self,b):
   data=self.read(len(b));b[:len(data)]=data;return len(data)
  def close(self):
   if not self.closed:self.f.close()
   super().close()
 class Parquet:
  def __init__(self,path,*a,**kw):
   path=str(Path(path).resolve())
   if path not in allowed_pf:raise ScopeLimit('unapproved Parquet body '+path)
   self.path=path;self.file=Counted(path);kw['memory_map']=False;kw['pre_buffer']=False;self.pf=pq.ParquetFile(self.file,*a,**kw)
  def __enter__(self):return self
  def __exit__(self,*args):self.close()
  def close(self):self.pf.close();self.file.close()
  def iter_batches(self,*a,**kw):
   entry=dict(path=self.path,row_groups=kw.get('row_groups'),columns=kw.get('columns'),batch_size=kw.get('batch_size'),decoded_rows=0,kind='target_typed_bucket' if self.path in parts else 'identity_columns_only')
   meter.scans.append(entry)
   try:
    for b in self.pf.iter_batches(*a,**kw):
     meter.rows(len(b));entry['decoded_rows']+=len(b);yield b
   finally:
    print(json.dumps(dict(stage='PHYSICAL_RG_COMPLETE',path=self.path,row_groups=entry['row_groups'],columns=entry['columns'],decoded_this_scan=entry['decoded_rows'],decoded_total=meter.decoded,file_bytes_total=meter.bytes,RSS_peak=meter.peak_rss)),flush=True)
    if self.path not in parts:self.close()
 before=[bind(p)for p in [AUTH,REQ,DESC,CODE,CAL,Path(__file__),H/'empty_rg_adapter.py']]
 stats_before=[{'path':p['path'],'bytes':Path(p['path']).stat().st_size,'mtime_ns':Path(p['path']).stat().st_mtime_ns,'reused_source_sha256':p['sha256'],'hash_evidence':p['hash_evidence']}for p in req['source_parts']]
 put('bindings_before.json',before);put('source_stats_before.json',stats_before);put('read_started.json',{'pid':os.getpid(),'at':datetime.now(timezone.utc).isoformat(),'command':[sys.executable,str(Path(__file__).resolve())],'authority':bind(AUTH)})
 print(json.dumps({'stage':'READ_START','pid':os.getpid(),'period':req['period'],'fields':req['source_projection_fields'],'Arrow_threads':2,'raw_ZIP_string_body_reads':0}),flush=True)
 spec=importlib.util.spec_from_file_location('shared_ohlcv_bound_G2',CODE);mod=importlib.util.module_from_spec(spec);sys.modules[spec.name]=mod;spec.loader.exec_module(mod);mod.Path=BudgetPath;mod.pq=types.SimpleNamespace(ParquetFile=Parquet)
 try:
  Adapter=repaired_adapter(mod.LegacyStocks);adapter=Adapter(str(DESC));fields=req['source_projection_fields'];rows=[];counts={i:0 for i in ids};writer=None
  try:
   for b in adapter.iter_batches(fields=fields,start=req['period']['start'],end=req['period']['end'],native_keys=ids,availability_policy='assumed_model',model_id=desc['availability_model_id'],as_of=req['score_at'],batch_size=2048,row_group_selection=req['row_group_selection']):
    t=pa.Table.from_batches([b])
    for f in ['open','high','low','close','volume','closeadj','closeunadj']:t=t.append_column(f+'_purpose_quality_ready',adapter.purpose_field_quality(t,[f]))
    for r in t.to_pylist():
     i=r['native_security_id'];assert i in ids;counts[i]+=1
     if counts[i]>req['logical_source_rows_per_native_cap']or len(rows)>=req['logical_total_cap']:raise ScopeLimit('logical rows budget')
     rows.append(r)
    if writer is None:writer=pq.ParquetWriter(H/'observations_checkpoint.parquet',t.schema,compression='zstd')
    writer.write_table(t);put('checkpoint_progress.json',{'selected_rows':len(rows),'per_ID':counts,'complete':False});print(json.dumps({'stage':'SELECTED_BATCH','selected':len(rows),'per_ID':counts}),flush=True)
  finally:
   if writer is not None:writer.close()
  assert len({(r['native_security_id'],r['date'])for r in rows})==len(rows)
  observed=pa.Table.from_pylist(rows);pq.write_table(observed,H/'observed_OHLCV_REAL.parquet',compression='zstd')
  cal=pd.read_csv(CAL);cal=cal[['session_date','close']].rename(columns={'close':'calendar_bar_close_at'});cal['calendar_assumed_available_at']=pd.to_datetime(cal.calendar_bar_close_at,utc=True).shift(-1);cal=cal.loc[cal.session_date.between(req['period']['start'],req['period']['end'])].copy();cal.session_date=pd.to_datetime(cal.session_date);cal.calendar_bar_close_at=pd.to_datetime(cal.calendar_bar_close_at,utc=True)
  actual=observed.to_pandas();actual['session_date']=pd.to_datetime(actual['date']);actual=actual.drop(columns='date');packet=[];quality=[];score=pd.Timestamp(req['score_at'])
  for pid in ids:
   d=cal.merge(actual.loc[actual.native_security_id.eq(pid)],on='session_date',how='left',validate='one_to_one',indicator=True);has=d._merge.eq('both');d['native_security_id']=pid;d['source_observation_present']=has;d['security_id']='SHARADAR:'+str(pid);d['origin']='REAL';d['score_at']=score
   for f in ['assumed_available_at','bar_close_at']:d[f]=pd.to_datetime(d[f],utc=True)
   assert d.loc[has,'published_at'].isna().all()and d.loc[has,'available_at'].isna().all()
   assert d.loc[has,'bar_close_at'].eq(d.loc[has,'calendar_bar_close_at']).all()
   assert d.loc[has,'assumed_available_at'].eq(d.loc[has,'calendar_assumed_available_at']).all()
   qc={'native_id':pid,'calendar_rows':len(d),'observed':int(has.sum()),'missing':int((~has).sum()),'field_issue_mask_counts_observed':d.loc[has,'field_issue_mask'].value_counts(dropna=False).to_dict(),'fields':{}}
   available=has & d.assumed_available_at.notna() & d.assumed_available_at.le(score)
   for f in ['open','high','low','close','volume','closeadj','closeunadj']:
    finite=has & np.isfinite(d[f]);domain=finite & (d[f].ge(0)if f=='volume'else d[f].gt(0));q=d[f+'_purpose_quality_ready'].eq(True);d[f+'_usable']=has & domain & q & available;qc['fields'][f]={'finite':int(finite.sum()),'zero_observed':int((has & d[f].eq(0)).sum()),'negative_observed':int((has & d[f].lt(0)).sum()),'quality_rejected':int((has & ~q).sum()),'usable':int(d[f+'_usable'].sum())}
   for f in ['parquet_physical_ordinal','source_row_offset','source_row_group','field_issue_mask']:d[f]=pd.array(d[f],dtype='Int64')
   d=d.drop(columns='_merge');packet.append(d);quality.append(qc)
  frame=pd.concat(packet,ignore_index=True);table=pa.Table.from_pandas(frame,preserve_index=False);assert len(frame)<=req['expected_grid_rows_cap']and table.nbytes<req['output_bytes_cap'];pq.write_table(table,H/'OHLCV_grid_REAL.parquet',compression='zstd');cal.to_csv(H/'expected_sessions.csv',index=False)
  # Only cached projection, no new source decoding: last5 sessions for C exact samebasis.
  last5=frame.groupby('native_security_id',group_keys=False).tail(5);pq.write_table(pa.Table.from_pandas(last5,preserve_index=False),H/'C_last5_projection.parquet',compression='zstd')
  put('quality_counts.json',quality);put('actual_io_trace.json',meter.report());put('empty_group_skips.json',getattr(adapter,'empty_group_skips',[]));put('bindings_after.json',[bind(b['path'])for b in before]);assert before==load(H/'bindings_after.json')
  stats_after=[{'path':p['path'],'bytes':Path(p['path']).stat().st_size,'mtime_ns':Path(p['path']).stat().st_mtime_ns,'reused_source_sha256':p['sha256'],'hash_evidence':p['hash_evidence']}for p in req['source_parts']];assert stats_before==stats_after;put('source_stats_after.json',stats_after)
  assert meter.decoded==req['combined_source_decode_upper'];assert pq.read_table(H/'OHLCV_grid_REAL.parquet').equals(table,check_metadata=False)
  outbytes=sum(p.stat().st_size for p in H.iterdir()if p.is_file());assert outbytes<req['output_bytes_cap']
  put('read_result.json',{'status':'PASS_EXECUTOR_SHARED_REAL_INPUT_PENDING_ROOT','pid':os.getpid(),'actual_exit':0,'observed_rows':len(rows),'grid_rows':len(frame),'sessions_per_native':len(cal),'per_ID_counts':counts,'actual_decoded_rows':meter.decoded,'actual_file_bytes_read':meter.bytes,'peak_rss':meter.peak_rss,'ru_maxrss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'output_bytes_current':outbytes,'source_parts':req['source_parts'],'packet':bind(H/'OHLCV_grid_REAL.parquet'),'observed':bind(H/'observed_OHLCV_REAL.parquet'),'C_last5':bind(H/'C_last5_projection.parquet'),'raw_ZIP_string_body_reads':0,'actual_available_published':None,'assumed_model':desc['availability_model_id'],'basis':'OHLC splitadjusted; closeadj totalreturn-adjusted; closeunadj separately retained; volume vendor splitadjusted basis; no additionaladjustment','RSI_seed_unchanged':True,'C_consumption':'WAIT_ROOT_INPUT_ACCEPTANCE','factor_values_computed':0})
  print(json.dumps({'stage':'COMPLETE','observed':len(rows),'grid':len(frame),'bytes_read':meter.bytes,'decoded':meter.decoded,'RSS':meter.peak_rss}),flush=True)
 except BaseException as e:
  put('read_failure.json',{'error':str(e),'traceback':traceback.format_exc(),'actual_io':meter.report(),'restart_source_allowed':False});raise
if __name__=='__main__':
 class Tee:
  def __init__(self,*streams):self.streams=streams
  def write(self,s):
   for f in self.streams:f.write(s);f.flush()
   return len(s)
  def flush(self):
   for f in self.streams:f.flush()
 log=open(H/'run.log','x',buffering=1);sys.stdout=Tee(sys.stdout,log);sys.stderr=Tee(sys.stderr,log)
 print('COMMAND '+sys.executable+' '+str(Path(__file__).resolve())+' '+' '.join(sys.argv[1:]),flush=True)
 main()

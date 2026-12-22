"""Bounded existing G2 projection + unchanged purpose flags. No indicator calculation."""
from pathlib import Path
import io,json,hashlib,importlib.util,types,sys,os,resource,traceback
from datetime import datetime,timezone
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
import pandas as pd,numpy as np,psutil
H=Path(__file__).resolve().parent;BOARD=H.parents[2];S5=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收'
import argparse
from empty_rg_adapter import repaired_adapter
pa.set_cpu_count(2);pa.set_io_thread_count(2)
args=argparse.ArgumentParser();args.add_argument('--budget-authorization',required=True);args.add_argument('--workflow-authorization',required=True);CLI=args.parse_args()
AUTH=Path(CLI.budget_authorization).resolve();WORKFLOW=Path(CLI.workflow_authorization).resolve()
B_OLD=BOARD/'研究推进_2026-12-01/阶段6计算正确性验收/B_RSI首批真实输入预检_v1'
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
 if (H/'retry_price_read_started.json').exists():raise ScopeLimit('prior retry exists; no blindrerun')
 if not (B_OLD/'read_failure.json').exists():raise ScopeLimit('specific old failure evidence required')
 auth=load(AUTH);pre=load(B_OLD/'reader_io_preflight.json');desc=load(DESC);workflow=load(WORKFLOW)
 assert workflow['workflow_id']=='FACTOR_RESEARCH_PARALLEL_ARCHIVE_NUMERIC_V4_20261201' and workflow['goal_status']=='active'
 assert auth['physical_decode_rows_cap']==2500000 and auth['physical_compressed_bytes_cap']==536870912
 assert auth['logical_selected_source_rows_cap']==2400 and auth['logical_per_security_rows_cap']==800
 assert load(H/'empty_rg_validation.json')['status']=='PASS_LOCAL_EMPTY_RG_REPAIR_ARTIFICIAL_ONLY'
 ids=pre['selected_native_ids'];assert ids==[107345,108317,108939]
 assert pre['unified_projected_candidate_typed_rows_upper']+1289<=auth['physical_decode_rows_cap']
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
 before=[bind(p) for p in [AUTH,WORKFLOW,DESC,CODE,Path(__file__),H/'empty_rg_adapter.py',B_OLD/'expected_sessions.csv',B_OLD/'reader_io_preflight.json',B_OLD/'read_failure.json',S5/'A_阶段5统一入口收尾_v1/reader.py',S5/'B_行情资格规模/missing_prices_increment_v1/mapping_contract.json']]
 print(json.dumps(dict(stage='READ_START',pid=os.getpid(),ids=ids,start=pre['start'],end=pre['endpoint'],score=pre['score_at_utc'],physical_rows_cap=auth['physical_decode_rows_cap'],physical_file_bytes_cap=auth['physical_compressed_bytes_cap'],raw_string_or_ZIP_body_reads=0,arrow_cpu_threads=pa.cpu_count(),arrow_io_threads=pa.io_thread_count())),flush=True)
 put('retry_read_bindings_before.json',before);put('retry_price_read_started.json',dict(pid=os.getpid(),at_utc=datetime.now(timezone.utc).isoformat(),authority=bind(AUTH),origin='REAL',factor_calculations=0))
 loader=importlib.util.spec_from_file_location('B_rsi_exact_G2',CODE);mod=importlib.util.module_from_spec(loader);sys.modules[loader.name]=mod;loader.loader.exec_module(mod)
 # Local metering only; no approved source/module files modified.
 mod.Path=BudgetPath;mod.pq=types.SimpleNamespace(ParquetFile=Parquet)
 try:
  Adapter=repaired_adapter(mod.LegacyStocks);adapter=Adapter(str(DESC))
  fields=['native_security_id','security_id','ticker','date','close','field_issue_mask','bar_close_at','parquet_physical_ordinal','source_row_group','source_row_offset','source_snapshot_id','source_file_id','source_lastupdated_date','assumed_available_at','published_at','available_at','availability_model_id','native_key_state']
  rows=[];counts={i:0 for i in ids}
  cache=None
  try:
   for b in adapter.iter_batches(fields=fields,start='2018-01-02',end='2020-12-31',native_keys=ids,availability_policy='assumed_model',model_id=desc['availability_model_id'],as_of=pre['score_at_utc'],batch_size=2048,row_group_selection=pre['unified_rowgroup_selection']):
    table=pa.Table.from_batches([b]);table=table.append_column('purpose_field_quality_ready',adapter.purpose_field_quality(table,['close']))
    for row in table.to_pylist():
     i=row['native_security_id'];assert i in ids;counts[i]+=1
     if counts[i]>auth['logical_per_security_rows_cap'] or sum(counts.values())>auth['logical_selected_source_rows_cap']:raise ScopeLimit('selected source row cap')
     rows.append(row)
    if cache is None:cache=pq.ParquetWriter(H/'selected_observations_checkpoint.parquet',table.schema,compression='zstd')
    cache.write_table(table)
    put('selected_checkpoint_progress.json',dict(selected_rows=len(rows),per_ID_counts=counts,last_selected_source_ordinal=rows[-1]['parquet_physical_ordinal'] if rows else None,complete=False))
  finally:
   if cache is not None:cache.close()
  assert len({(r['native_security_id'],r['date']) for r in rows})==len(rows)
  assert len({r['parquet_physical_ordinal'] for r in rows})==len(rows)
  observed=pa.Table.from_pylist(rows);assert observed.nbytes<auth['output_bytes_cap']
  pq.write_table(observed,H/'observed_prices_REAL.parquet',compression='zstd')
  frame=observed.to_pandas();frame['session_date']=pd.to_datetime(frame['date']);frame=frame.drop(columns='date')
  grid=pd.read_csv(B_OLD/'expected_sessions.csv',parse_dates=['session_date','close_at','assumed_available_at']);grid=grid.rename(columns={'close_at':'calendar_bar_close_at','assumed_available_at':'calendar_assumed_available_at'})
  packet=[];qc=[];score=pd.Timestamp('2021-01-04T21:00:00Z')
  for pid in ids:
   actual=frame.loc[frame.native_security_id.eq(pid)].copy()
   merged=grid.merge(actual,on='session_date',how='left',validate='one_to_one',indicator=True);has=merged['_merge'].eq('both')
   merged['native_security_id']=pid;merged['security_id']='SHARADAR:'+str(pid);merged['origin']='REAL'
   merged['source_observation_present']=has
   merged['assumed_available_at']=pd.to_datetime(merged.assumed_available_at,utc=True)
   merged['calendar_assumed_available_at']=pd.to_datetime(merged.calendar_assumed_available_at,utc=True)
   merged['bar_close_at']=pd.to_datetime(merged.bar_close_at,utc=True)
   merged['calendar_bar_close_at']=pd.to_datetime(merged.calendar_bar_close_at,utc=True)
   assert merged.loc[has,'assumed_available_at'].eq(merged.loc[has,'calendar_assumed_available_at']).all()
   assert merged.loc[has,'bar_close_at'].eq(merged.loc[has,'calendar_bar_close_at']).all()
   assert merged.loc[has,'published_at'].isna().all() and merged.loc[has,'available_at'].isna().all()
   finite=has & merged.close.map(lambda x:pd.notna(x) and np.isfinite(x));positive=finite & merged.close.gt(0)
   quality=merged.purpose_field_quality_ready.eq(True);available=has & merged.assumed_available_at.notna() & merged.assumed_available_at.le(score)
   merged['available_by_signal']=available;merged['input_usable']=has & positive & quality & available
   reason=np.full(len(merged),'VALID_OBSERVATION',dtype=object)
   reason[~has]='MISSING_SOURCE_OBSERVATION'
   reason[has & ~finite]='NONFINITE_OR_NULL_SOURCE_CLOSE'
   reason[finite & ~positive]='NONPOSITIVE_SOURCE_CLOSE'
   reason[has & ~quality]='PURPOSE_CLOSE_QUALITY_REJECT'
   reason[has & ~available]='ASSUMED_TIME_UNAVAILABLE'
   merged['missing_or_invalid_reason']=reason
   # Metadata-only consecutive-history counters, no gains/losses/RSI values.
   streak=0;segment=0;streaks=[];segments=[];seed_dates=[]
   for date,usable in zip(merged.session_date,merged.input_usable):
    if not usable:streak=0;segments.append(None);streaks.append(0)
    else:
     if streak==0:segment+=1
     streak+=1;segments.append(segment);streaks.append(streak)
     if streak==15:seed_dates.append(str(date.date()))
   merged['consecutive_usable_bars']=streaks;merged['finite_segment_id']=pd.array(segments,dtype='Int64')
   merged['score_at']=score;merged['actual_published_at']=pd.Series(pd.NaT,index=merged.index,dtype='datetime64[ns, UTC]');merged['actual_available_at']=pd.Series(pd.NaT,index=merged.index,dtype='datetime64[ns, UTC]')
   # Keep precision/source locator nullable integers, never float sourceIDs.
   for col in ['parquet_physical_ordinal','source_row_offset','source_row_group','field_issue_mask']:merged[col]=pd.array(merged[col],dtype='Int64')
   merged=merged.drop(columns='_merge')
   packet.append(merged)
   qc.append(dict(permaticker=pid,expected_bars=len(merged),source_rows=int(has.sum()),missing_source=int((~has).sum()),nonfinite=int((has & ~finite).sum()),nonpositive=int((finite & ~positive).sum()),purpose_quality_rejected=int((has & ~quality).sum()),unavailable=int((has & ~available).sum()),usable=int(merged.input_usable.sum()),reason_counts=merged.missing_or_invalid_reason.value_counts().to_dict(),seed_candidate_dates=seed_dates,endpoint_source_present=bool(has.iloc[-1]),endpoint_input_usable=bool(merged.input_usable.iloc[-1]),endpoint_consecutive_usable_bars=int(streaks[-1]),minimum15_at_endpoint=bool(streaks[-1]>=15),actual_RSI_values=0))
  out=pd.concat(packet,ignore_index=True);table=pa.Table.from_pandas(out,preserve_index=False);assert len(out)==2268 and table.nbytes<auth['output_bytes_cap']
  pq.write_table(table,H/'RSI_input_grid_REAL.parquet',compression='zstd')
  total_output=sum(p.stat().st_size for p in H.iterdir() if p.is_file())
  if total_output>auth['output_bytes_cap']:raise ScopeLimit('total output cap')
  put('quality_counts.json',qc);put('empty_group_skip_trace.json',getattr(adapter,'empty_group_skips',[]));put('retry_actual_io_trace.json',meter.report());put('retry_read_bindings_after.json',[bind(p['path']) for p in before]);assert before==load(H/'retry_read_bindings_after.json')
  reread=pq.read_table(H/'RSI_input_grid_REAL.parquet');assert reread.equals(table,check_metadata=False)
  # Verify selected observedclose/ordinal values survived grid join exactly.
  back=reread.to_pandas().loc[lambda d:d.source_observation_present]
  key=['native_security_id','session_date'];right=frame.set_index(key).sort_index();left=back.set_index(key).sort_index()
  assert left.index.equals(right.index) and np.array_equal(left.close.to_numpy(),right.close.to_numpy(),equal_nan=True)
  assert left.parquet_physical_ordinal.astype('int64').tolist()==right.parquet_physical_ordinal.astype('int64').tolist()
  put('read_result.json',dict(status='PASS_BOUNDED_REAL_INPUT_PREPARATION_PENDING_ROOT',origin='REAL',selected_ids=ids,observed_rows=len(rows),grid_rows=len(out),per_ID_counts=counts,total_table_bytes=table.nbytes,price_packet=bind(H/'RSI_input_grid_REAL.parquet'),observed_packet=bind(H/'observed_prices_REAL.parquet'),actual_decoded_rows=meter.decoded,actual_file_read_bytes=meter.bytes,observed_rss_peak_bytes=meter.peak_rss,source_snapshot=adapter.spec['source']['source_snapshot_id'],native_scope='sameclass native snapshot, historicalqualification backcast assumptions retained',availability_model=desc['availability_model_id'],score_at=score.isoformat(),RSI_values_computed=0,root_acceptance=None))
  print(json.dumps(dict(status='PASS_BOUNDED_REAL_INPUT_PREP',observed_rows=len(rows),grid_rows=len(out),decoded_rows=meter.decoded,actual_readbytes=meter.bytes,peakRSS=meter.peak_rss,per_ID_counts=counts)))
 except BaseException as e:
  put('retry_read_failure.json',dict(error=str(e),traceback=traceback.format_exc(),actual_io=meter.report(),source_restart_allowed=False,RSI_values=0));raise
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

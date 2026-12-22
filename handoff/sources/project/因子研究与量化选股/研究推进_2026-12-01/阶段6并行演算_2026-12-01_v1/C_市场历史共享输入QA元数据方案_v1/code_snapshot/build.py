"""One authorized counted-source pass. Per-RG commits survive downstream failures."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import io,json,hashlib,os,time,resource,signal,shutil,gzip,csv,traceback,gc
from datetime import datetime,timezone
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from scope_gate import verify_contract
from input_kernel import derive
H=Path(__file__).resolve().parent;OUT=H/'production';STOP=False

def load(p):return json.loads(Path(p).read_text())
def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb')as f:
  while b:=f.read(1024**2):h.update(b)
 return h.hexdigest()
def atomic(p,x):
 p=Path(p);p.parent.mkdir(parents=True,exist_ok=True);tmp=p.with_name(p.name+'.tmp');tmp.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n');os.replace(tmp,p)
def stop(sig,frame):
 global STOP;STOP=True
class Counted(io.RawIOBase):
 def __init__(self,path,cap):self.f=open(path,'rb');self.count=0;self.cap=cap
 def readable(self):return True
 def seekable(self):return True
 def seek(self,o,w=0):return self.f.seek(o,w)
 def tell(self):return self.f.tell()
 def read(self,n=-1):
  if n<0:n=os.fstat(self.f.fileno()).st_size-self.tell()
  if n>self.cap-self.count:raise RuntimeError('COUNTED_SOURCE_READ_CAP_BEFORE_IO')
  b=self.f.read(n);self.count+=len(b);return b
 def readinto(self,b):
  data=self.read(len(b));b[:len(data)]=data;return len(data)
 def close(self):
  if not self.closed:self.f.close()
  super().close()

def main():
 c=load(H/'contract.json');ready=load(H/'READY.json')
 for b in ready['core_files']:
  if Path(b['path']).stat().st_size!=b['bytes']or sha(b['path'])!=b['sha256']:raise RuntimeError('FROZEN_CODE_CHANGED')
 evidence=verify_contract(c['run_scope']);atomic(H/'runtime_scope_gate.json',evidence);bud=c['budgets'];free=shutil.disk_usage(H).free
 if free<bud['disk_free_precheck_bytes']:raise RuntimeError('INSUFFICIENT_FREE_DISK_BEFORE_SOURCE')
 plan=load(c['source_plan']['path']);store=load(c['store_manifest']['path']);assert store['status']=='COMPLETE'and store['data_complete']and store['scope']=='ALL_SOURCE_ROWS'and store['version']=='full-daily-v1'
 assert len(plan['parts'])==64 and sum(len(p['row_groups'])for p in plan['parts'])==731
 for part in plan['parts']:
  p=Path(part['path']);s=p.stat();assert(s.st_size,s.st_mtime_ns)==(part['bytes'],part['mtime_ns'])
 with gzip.open(c['calendar']['path'],'rt')as f:cal=list(csv.DictReader(f))
 cal_days=np.array([r['session_date']for r in cal],dtype='datetime64[D]').astype(np.int64);cal_close=np.array([int(datetime.fromisoformat(r['close']).timestamp()*10**9)for r in cal],dtype=np.int64);score=int(datetime.fromisoformat(c['run_scope']['score_at']).timestamp()*10**9)
 pa.set_cpu_count(2);pa.set_io_thread_count(2);signal.signal(signal.SIGINT,stop);signal.signal(signal.SIGTERM,stop);OUT.mkdir(exist_ok=True);statepath=OUT/'state.json';contractsha=sha(H/'contract.json');t0=time.monotonic();log=(H/'run.log').open('a',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 if statepath.exists():
  state=load(statepath);assert state['contract_sha256']==contractsha and state['READY_sha256']==sha(H/'READY.json')
 else:
  state={'status':'PARTIAL','complete':False,'contract_sha256':contractsha,'READY_sha256':sha(H/'READY.json'),'started_at':datetime.now(timezone.utc).isoformat(),'buckets':{},'source_actual_bytes':0,'physical_rows':0,'source_RG_reads':0,'output_bytes':0,'completed_buckets':0,'source_row_groups':{}};atomic(statepath,state)
 atomic(H/'started.json',{'PID':os.getpid(),'command':[sys.executable,str(H/'build.py')],'start_utc':datetime.now(timezone.utc).isoformat(),'disk_free_before':free,'resuming_existing_commits':bool(state['buckets']),'READY_sha256':sha(H/'READY.json')});say({'stage':'START','PID':os.getpid(),'free_disk_bytes':free,'resume':bool(state['buckets'])})
 def persist():state['updated_at']=datetime.now(timezone.utc).isoformat();atomic(statepath,state)
 def writepart(path,table):
  tmp=path.with_name(path.name+'.uncommitted');path.parent.mkdir(parents=True,exist_ok=True);pq.write_table(table,tmp,compression='zstd',compression_level=3,row_group_size=65536);os.replace(tmp,path);s=path.stat();record={'path':str(path),'rows':table.num_rows,'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':sha(path)};state['output_bytes']+=s.st_size
  if state['output_bytes']>bud['reusable_derived_output_cap_bytes']:raise RuntimeError('DERIVED_OUTPUT_BUDGET_EXCEEDED_COMMITS_PRESERVED')
  return record
 active_counted=None
 try:
  for part in plan['parts']:
   k=str(part['bucket']);entry=state['buckets'].setdefault(k,{'state':'SOURCE_PARTIAL','source_parts':[],'source_actual_bytes':0,'source_rows':0});persist()
   if entry['state']=='COMPLETE':say({'stage':'SKIP_COMMITTED_BUCKET','bucket':int(k),'source_reads':0});continue
   remaining=[g for g in part['row_groups']if str(part['bucket'])+':'+str(g['row_group'])not in state['source_row_groups']]
   started_uncommitted=[key for key,rec in state['source_row_groups'].items()if key.startswith(k+':')and rec['status']!='COMMITTED']
   if started_uncommitted:raise RuntimeError('UNCOMMITTED_STARTED_SOURCE_RG_NEEDS_RECONCILIATION_NO_REREAD:'+str(started_uncommitted))
   counted=None;pf=None;lastcount=0
   if remaining:
    counted=Counted(part['path'],bud['actual_read_cap_bytes']);active_counted=counted;pf=pq.ParquetFile(pa.PythonFile(counted,mode='r'),pre_buffer=False);assert pf.metadata.num_row_groups==len(part['row_groups'])and pf.metadata.num_rows==part['rows'];assert pf.schema_arrow.metadata.get(b'snapshot_id',b'').decode()=='sharadar-full-history-2026-12-01-fixed-snapshot'
   offset=0
   for group in part['row_groups']:
    rg=group['row_group'];key=k+':'+str(rg);nr=group['rows']
    if key in state['source_row_groups']:offset+=nr;continue
    if STOP:raise InterruptedError('SAFE_STOP_BEFORE_NEXT_SOURCE_RG')
    state['source_row_groups'][key]={'status':'READ_STARTED','bucket':int(k),'RG':rg,'physical_rows':nr,'output_path':str(OUT/'source'/('bucket_'+k.zfill(2))/('rg_'+str(rg).zfill(3)+'.parquet'))};persist();say({'stage':'SOURCE_RG_START','bucket':int(k),'RG':rg,'rows':nr})
    tab=pf.read_row_group(rg,columns=c['run_scope']['source_columns'],use_threads=True);assert tab.num_rows==nr
    if tab.nbytes>bud['process_column_buffer_cap_bytes']:raise RuntimeError('SOURCE_BUFFER_LIMIT')
    physical=pa.array(np.arange(offset,offset+nr,dtype=np.int64));tab=tab.append_column('typed_bucket_physical_ordinal',physical);offset+=nr
    dates=tab['date'];keep=pc.and_(pc.greater_equal(dates,pa.scalar(datetime.fromisoformat('1997-12-31').date(),type=pa.date32())),pc.less_equal(dates,pa.scalar(datetime.fromisoformat('2020-12-31').date(),type=pa.date32())));kept=pc.filter(tab,keep);future=pc.sum(pc.cast(pc.greater(dates,pa.scalar(datetime.fromisoformat('2020-12-31').date(),type=pa.date32())),pa.int64())).as_py() or 0
    rec=writepart(Path(state['source_row_groups'][key]['output_path']),kept);rec.update(source_bucket=int(k),source_RG=rg,source_physical_rows=nr,future_rows_excluded=future,source_path=part['path'],source_file_bytes=part['bytes'],source_file_mtime_ns=part['mtime_ns'])
    used=counted.count-lastcount;lastcount=counted.count;entry['source_actual_bytes']+=used;state['source_actual_bytes']+=used;state['physical_rows']+=nr;state['source_RG_reads']+=1;entry['source_rows']+=nr;entry['source_parts'].append(rec);state['source_row_groups'][key].update(status='COMMITTED',output=rec,actual_read_bytes=used);persist();say({'stage':'SOURCE_RG_COMMITTED','bucket':int(k),'RG':rg,'historical_rows':kept.num_rows,'future_excluded':future,'actual_bytes':used,'global_bytes':state['source_actual_bytes'],'RSS_Darwin':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss})
    del tab,kept
    if resource.getrusage(resource.RUSAGE_SELF).ru_maxrss>bud['RSS_cap_bytes']:raise RuntimeError('RSS_BUDGET_REACHED_AFTER_COMMIT')
    if state['source_actual_bytes']>c['global_limits']['global_actual_read_bytes_cap']:raise RuntimeError('GLOBAL_READ_BUDGET_REACHED')
   if pf is not None:
    pf.close();counted.close();active_counted=None;s=Path(part['path']).stat();assert(s.st_size,s.st_mtime_ns)==(part['bytes'],part['mtime_ns'])
   entry['state']='SOURCE_COMPLETE_DERIVED_PENDING';persist()
   # Read only own already-committed historical slices; never re-open source for postprocessing.
   tables=[pq.ParquetFile(x['path']).read()for x in entry['source_parts']];source=pa.concat_tables(tables);del tables
   if source.nbytes>bud['process_column_buffer_cap_bytes']:raise RuntimeError('BUCKET_SOURCE_BUFFER_LIMIT')
   daily,monthly,qc=derive(source,cal_days,cal_close,score);entry['daily']=writepart(OUT/'daily'/('bucket_'+k.zfill(2)+'.parquet'),daily);entry['monthly']=writepart(OUT/'monthly'/('bucket_'+k.zfill(2)+'.parquet'),monthly);entry['quality_counts']=qc;entry['state']='COMPLETE';state['completed_buckets']=sum(x['state']=='COMPLETE'for x in state['buckets'].values());persist();say({'stage':'BUCKET_COMPLETE','bucket':int(k),'completed_buckets':state['completed_buckets'],'daily_rows':daily.num_rows,'monthly_rows':monthly.num_rows,'quality':qc,'output_bytes':state['output_bytes'],'RSS_Darwin':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss});del source,daily,monthly;gc.collect();pa.default_memory_pool().release_unused()
   if resource.getrusage(resource.RUSAGE_SELF).ru_maxrss>bud['RSS_cap_bytes']:raise RuntimeError('RSS_BUDGET_REACHED_AFTER_BUCKET_COMMIT')
   if STOP:raise InterruptedError('SAFE_STOP_AFTER_BUCKET_COMMIT')
  assert state['source_RG_reads']==731 and state['physical_rows']==45634071 and state['completed_buckets']==64
  state['status']='COMPLETE';state['complete']=True;state['completed_at']=datetime.now(timezone.utc).isoformat();persist();result={'actual_exit':0,'PID':os.getpid(),'elapsed_seconds':time.monotonic()-t0,'source_actual_bytes':state['source_actual_bytes'],'source_RG_reads':state['source_RG_reads'],'physical_rows':state['physical_rows'],'completed_buckets':64,'output_bytes':state['output_bytes'],'RSS_Darwin_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'disk_free_after':shutil.disk_usage(H).free,'new_original_ZIP_or_string_reads':0,'new_huge_input_hashes':0,'factor_or_qcut_or_tail_or_regression_runs':0,'controller_input_signoff':None};atomic(H/'run_result.json',result);say({'stage':'COMPLETE',**result});log.close()
 except BaseException as exc:
  if active_counted is not None:
   delta=max(0,active_counted.count-lastcount);state['source_actual_bytes']+=delta;entry['source_actual_bytes']+=delta;state['uncommitted_attempt_actual_bytes']=delta
  state['status']='PARTIAL_STOPPED_OR_FAILED';state['complete']=False;state['last_error']={'type':type(exc).__name__,'message':str(exc),'traceback':traceback.format_exc()};persist();atomic(H/'failure.json',{'PID':os.getpid(),'error':state['last_error'],'source_RG_reads':state['source_RG_reads'],'completed_buckets':state['completed_buckets'],'instruction':'Do not rereadREAD_STARTED uncommitted RG. Repair/reconcile outputs or continue remaining committed prefix under same contract only.'});say({'stage':'FAILED_OR_STOPPED','error':str(exc),'completed_buckets':state['completed_buckets']});raise
if __name__=='__main__':main()

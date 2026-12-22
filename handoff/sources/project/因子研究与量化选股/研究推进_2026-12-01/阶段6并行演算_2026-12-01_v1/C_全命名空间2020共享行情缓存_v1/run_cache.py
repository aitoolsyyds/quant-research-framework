"""One authorized legacy typed pass, sparse bounded output. No factors, no auto restart."""
from pathlib import Path
from datetime import date,datetime,timezone
from collections import Counter
import json,hashlib,sys,os,io,types,importlib.util,resource,time,traceback,csv,shutil,tracemalloc
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
import pandas as pd,numpy as np,psutil
H=Path(__file__).resolve().parent
PRICE=['open','high','low','close','closeadj','volume']

def load(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'BOUND_SMALL_FILE_CHANGED '+str(p);return p

def put(n,obj):
 p=H/n;p.parent.mkdir(parents=True,exist_ok=True);tmp=p.with_name(p.name+'.tmp');tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n');tmp.replace(p)

class ScopeLimit(RuntimeError):pass

class Meter:
 def __init__(self,limits):
  self.limits=limits;self.bytes=0;self.decoded=0;self.reads=[];self.scans=[];self.completed=[];self.current_path=None;self.peak=0;self.arrow_peak=0
 def reserve(self,n):
  if n<0 or self.bytes+n>self.limits['actual_input_file_read_bytes']:raise ScopeLimit('INPUT_BYTES_LIMIT_BEFORE_READ')
 def charge(self,n,event):self.bytes+=n;self.reads.append(event|{'bytes':n})
 def rows(self,n):
  if self.decoded+n>self.limits['physical_decoded_rows']:raise ScopeLimit('DECODE_LIMIT')
  self.decoded+=n;self.sample()
 def sample(self):
  self.peak=max(self.peak,psutil.Process().memory_info().rss);self.arrow_peak=max(self.arrow_peak,pa.total_allocated_bytes())
  if self.peak>self.limits['process_RSS_bytes']:raise ScopeLimit('RSS_LIMIT')
 def report(self):return {'actual_file_bytes_read':self.bytes,'physical_decoded_rows':self.decoded,'peak_observed_RSS':self.peak,'ru_maxrss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'Arrow_peak_allocated':self.arrow_peak,'reads':self.reads,'scans':self.scans,'completed_RG_streams':self.completed}


def enrich(t,namespace,calendar,model_id):
 """Keep invalid values; append quality only. No membership/label filtering."""
 n=len(t)
 if not n:return t
 ids=t['native_security_id'].to_pylist();names=t['security_id'].to_pylist()
 if any(pid not in namespace or sid!='SHARADAR:'+str(pid) for pid,sid in zip(ids,names)):raise ScopeLimit('UNKNOWN_OR_WRONG_CLASS')
 if t['published_at'].null_count!=n or t['available_at'].null_count!=n:raise ScopeLimit('ACTUAL_CLOCK_MUST_REMAIN_NULL')
 if set(t['availability_model_id'].to_pylist())!={model_id}:raise ScopeLimit('ASSUMED_MODEL_CHANGED')
 if set(t['source_snapshot_id'].to_pylist())!={'sharadar-full-history-2026-12-01-fixed-snapshot'}:raise ScopeLimit('SNAPSHOT_CHANGED')
 days=t['date'].to_pylist();cl=t['bar_close_at'].to_pylist();av=t['assumed_available_at'].to_pylist()
 if any(d not in calendar or c!=calendar[d][0]or a!=calendar[d][1]for d,c,a in zip(days,cl,av)):raise ScopeLimit('CALENDAR_OR_ASSUMED_CLOCK_MISMATCH')
 bits={'open':0,'high':1,'low':2,'close':3,'volume':4,'closeadj':5}
 for f in PRICE:
  bitmask=(1<<8)|(1<<9)|(1<<bits[f])
  if f in ['open','high','low']:bitmask|=1<<7
  quality=pc.fill_null(pc.equal(pc.bit_wise_and(t['field_issue_mask'],pa.scalar(bitmask,pa.uint16())),0),False)
  domain=pc.fill_null(pc.and_(pc.is_finite(t[f]),pc.greater_equal(t[f],0)if f=='volume'else pc.greater(t[f],0)),False)
  t=t.append_column(f+'_purpose_quality_ready',quality);t=t.append_column(f+'_finite_domain_ready',domain)
 # Identity stays provider-conditioned; no new ticker mapping or qualification in cache.
 return t.append_column('origin',pa.array(['REAL']*n))


def main():
 if(H/'read_started.json').exists():raise ScopeLimit('PRIOR_START_NO_AUTOMATIC_RESTART')
 ready=load(H/'READY.json')
 for b in ready['bindings'].values():checked(b)
 cfg=load(H/'contract.json');auth=load(checked(cfg['authority']));assert auth['status']=='CONTROLLER_AUTHORIZE_ONCE_SHARED_FULL_NAMESPACE_2020_QUOTES_EXTRACTION'
 assert cfg['scope']==auth['scope']and cfg['budgets']==auth['budgets'];limits=cfg['budgets'];assert limits['fact_source_passes']==1
 if shutil.disk_usage(H).free<2*limits['output_bytes_max']:raise ScopeLimit('DISK_PRECHECK')
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 # All roles/metadata BEFORE first paid projection. Same approved consumer guard.
 vp=checked(cfg['v2_consumer_guard_helpers']);sp=importlib.util.spec_from_file_location('fixed_v2_cache_guard',vp);v=importlib.util.module_from_spec(sp);sys.modules[sp.name]=v;sp.loader.exec_module(v);consumer=v.Calculator();reg=load(cfg['guard_registry_path']);byid={x['source_id']:x for x in reg};future=load(checked(cfg['future26_requirements']));guards=[];stage=consumer.policy['stage5']
 for x in future['requirements']:
  sid=x['source_id'];roles=byid[sid]['stage6_required_validation_conditions']['explicit_input_bindings']
  for role in roles:
   fields=[f for f in role.get('actual_fields',[])if f in x['fields']]
   if not fields:continue
   d=consumer.reader.read_for_use(sid,role['input'],purpose='stage6_numeric_validation',**consumer.reader.guard_identity(),binding={'fields':fields},stage5_approval={k:stage['approval'][k]for k in ['path','sha256']});assert d.allowed;guards.append({'source_id':sid,'role':role['input'],'fields':fields,'allowed':d.allowed,'code':d.code})
 put('source_role_preflight.json',{'decisions':guards,'scope':'raw fields only; no formula/operator acceptance','source_body_reads_so_far':0})
 # Namespace and calendar scaffold, entirely metadata, no endpointeligible filter.
 master=pd.read_csv(checked(cfg['namespace_master']),usecols=['permaticker']);namespace=set(int(i)for i in master.permaticker);assert len(namespace)==21052
 with (H/'namespace.csv').open('w',newline='')as f:
  w=csv.writer(f);w.writerow(['native_security_id','security_id'])
  for pid in sorted(namespace):w.writerow([pid,'SHARADAR:'+str(pid)])
 cc=pd.read_csv(checked(cfg['calendar']),usecols=['session_date','open','close']);cc['assumed_available_at']=pd.to_datetime(cc['close'],utc=True).shift(-1);cc=cc.loc[cc.session_date.between('2020-01-02','2020-12-31')].copy();assert len(cc)==253;cc.to_csv(H/'calendar.csv',index=False)
 calendar={date.fromisoformat(r.session_date):(pd.Timestamp(r.close).to_pydatetime(),pd.Timestamp(r.assumed_available_at).to_pydatetime())for r in cc.itertuples()};desc=load(checked(cfg['descriptor']));meter=Meter(limits)
 typed={str(Path(p['path']).resolve()):p for p in cfg['source_parts']if p['kind']=='typed'};identity={str(Path(desc[k]).resolve())for k in ['overlay_identity','preunit_candidates']};allowed=set(typed)|identity
 hash_refs={str(Path(desc['bindings'][k]['path']).resolve())for k in ['B_store_manifest','B_bottom_reader','B_overlay_manifest','B_overlay','B_preunit','B_mapping','G2_coverage_receipt','G2_coverage_manifest']}
 BasePath=type(Path())
 class BudgetPath(BasePath):
  def read_bytes(self):
   p=str(self.resolve())
   if p not in hash_refs:raise ScopeLimit('UNAPPROVED_BINDING_BODY '+p)
   meter.reserve(self.stat().st_size);b=super().read_bytes();meter.charge(len(b),{'path':p,'kind':'small_G2_binding_hash','offset':0});return b
 class Counted(io.RawIOBase):
  def __init__(self,path):super().__init__();self.path=str(Path(path).resolve());self.f=open(path,'rb',buffering=0);self.size=os.fstat(self.f.fileno()).st_size
  def readable(self):return True
  def seekable(self):return True
  def tell(self):return self.f.tell()
  def seek(self,*a):return self.f.seek(*a)
  def read(self,n=-1):
   pos=self.f.tell();avail=max(0,self.size-pos);want=avail if n is None or n<0 else min(n,avail);meter.reserve(want);b=self.f.read(n);meter.charge(len(b),{'path':self.path,'kind':'Arrow_file_read','offset':pos});return b
  def readinto(self,b):data=self.read(len(b));b[:len(data)]=data;return len(data)
  def close(self):
   if not self.closed:self.f.close()
   super().close()
 class Parquet:
  def __init__(self,path,*args,**kwargs):
   self.path=str(Path(path).resolve())
   if self.path not in allowed:raise ScopeLimit('UNAPPROVED_PARQUET_BODY '+self.path)
   self.raw=Counted(self.path);kwargs.update(memory_map=False,pre_buffer=False);self.pf=pq.ParquetFile(self.raw,*args,**kwargs)
  def __enter__(self):return self
  def __exit__(self,*args):self.close()
  def close(self):self.pf.close();self.raw.close()
  def iter_batches(self,*args,**kwargs):
   scan={'path':self.path,'row_groups':kwargs.get('row_groups'),'columns':kwargs.get('columns'),'batch_size':kwargs.get('batch_size'),'decoded':0,'kind':'typed'if self.path in typed else'identity_only'}
   if self.path in typed and sorted(kwargs.get('columns',[]))!=cfg['physical_columns_exact']:raise ScopeLimit('EXACT_PHYSICAL_COLUMNS')
   meter.scans.append(scan);meter.current_path=self.path;success=False
   try:
    for batch in self.pf.iter_batches(*args,**kwargs):meter.rows(len(batch));scan['decoded']+=len(batch);yield batch
    success=True
   finally:
    scan['complete']=success
    if success:meter.completed.append({'path':self.path,'row_groups':scan['row_groups'],'decoded':scan['decoded'],'kind':scan['kind']})
    if self.path not in typed:self.close()
    if self.path in typed:put('checkpoint.json',{'status':'RUNNING','last_consumed_RG':scan,'source_bytes':meter.bytes,'decoded':meter.decoded,'note':'RG consumed, current writer may remain open; only closed_parts are committed','closed_parts':closed_parts})
 # Record one ownership handle before identity/body; any error preserves start marker.
 put('read_started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'command':[sys.executable,'-u','-B',str(H/'run_cache.py')],'authority':cfg['authority']});log=(H/'run.log').open('a',buffering=1)
 def say(obj):t=json.dumps(obj,ensure_ascii=False,default=str);print(t,flush=True);log.write(t+'\n')
 say({'stage':'START','pid':os.getpid(),'start':'2020-01-02','end':'2020-12-31','source_namespace':21052,'sessions':253,'typedRGs':731,'source_passes':1,'endpoint_pool_filter':False})
 baseline=None;writer=None;pending=[];pending_rows=0;current_part=None;part_rows=0;part_keys=set();closed_parts=[];observed=0;perdate=Counter();pernative=Counter();quality={f:{'purpose_rejected':0,'domain_rejected':0}for f in PRICE};start_time=time.monotonic()
 def output_bytes():return sum(p.stat().st_size for p in (H/'facts').glob('*.parquet'))if(H/'facts').exists()else 0
 def flush():
  nonlocal pending,pending_rows,writer
  if not pending:return
  t=pa.concat_tables(pending)
  if writer is None:writer=pq.ParquetWriter(H/'facts'/current_part,t.schema,compression='zstd')
  writer.write_table(t,row_group_size=8192);pending=[];pending_rows=0
 def close_part():
  nonlocal writer,pending,pending_rows,part_keys,part_rows
  if current_part is None:return
  flush()
  if writer is not None:writer.close();writer=None
  p=H/'facts'/current_part
  if p.exists():closed_parts.append({'path':str(p),'rows':part_rows,'bytes':p.stat().st_size,'sha256':sha(p)})
  say({'stage':'BUCKET_COMPLETE','bucket':current_part,'part_rows':part_rows,'output_rows':observed,'decoded':meter.decoded,'input_bytes':meter.bytes,'RSS':meter.peak,'elapsed_seconds':time.monotonic()-start_time});part_rows=0;part_keys=set()
 try:
  # All old code remains read-only. Runtime wrapper meters only exact authorized inputs.
  sp=importlib.util.spec_from_file_location('shared_namespace_G2',checked(cfg['adapter']));mod=importlib.util.module_from_spec(sp);sys.modules[sp.name]=mod;sp.loader.exec_module(mod);mod.Path=BudgetPath;mod.pq=types.SimpleNamespace(ParquetFile=Parquet)
  hp=checked(cfg['empty_group_adapter']);sp=importlib.util.spec_from_file_location('accepted_empty_RG',hp);helper=importlib.util.module_from_spec(sp);sp.loader.exec_module(helper);adapter=helper.repaired_adapter(mod.LegacyStocks)(str(checked(cfg['descriptor'])))
  assert meter.decoded==1289;put('identity_preflight.json',{'identity_rows':meter.decoded,'overlay_count':len(adapter.overlay),'preunit_count':len(adapter.candidates),'identity_not_new_price_facts':True,'source_bytes':meter.bytes,'actual_price_body_rows':0})
  for st in cfg['source_parts']:
   p=Path(st['path']);s=p.stat();assert(s.st_size,s.st_mtime_ns)==(st['bytes'],st['mtime_ns'])
  baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();arrow_base=pa.total_allocated_bytes();(H/'facts').mkdir(exist_ok=False)
  for b in adapter.iter_batches(fields=cfg['logical_fields'],start='2020-01-02',end='2020-12-31',native_keys=None,availability_policy='assumed_model',model_id=desc['availability_model_id'],as_of=None,batch_size=8192,row_group_selection=cfg['row_group_selection']):
   part=Path(meter.current_path).name
   if part!=current_part:close_part();current_part=part
   t=enrich(pa.Table.from_batches([b]),namespace,calendar,desc['availability_model_id']);n=len(t);assert n<=8192
   pids=t['native_security_id'].to_pylist();days=t['date'].to_pylist();bucket=typed[meter.current_path]['bucket']
   if any(pid%64!=bucket for pid in pids):raise ScopeLimit('BUCKET_NATIVE_MISMATCH')
   keys=list(zip(pids,days))
   if len(set(keys))!=n or any(k in part_keys for k in keys):raise ScopeLimit('DUPLICATE_NATIVE_DATE')
   part_keys.update(keys);perdate.update(str(d)for d in days);pernative.update(pids)
   for f in PRICE:
    quality[f]['purpose_rejected']+=n-pc.sum(t[f+'_purpose_quality_ready']).as_py();quality[f]['domain_rejected']+=n-pc.sum(t[f+'_finite_domain_ready']).as_py()
   observed+=n;part_rows+=n
   if observed>limits['observed_output_rows_max']:raise ScopeLimit('OUTPUT_ROW_LIMIT')
   pending.append(t);pending_rows+=n
   if pending_rows>=8192:flush()
   meter.sample()
   if output_bytes()>limits['output_bytes_max']:raise ScopeLimit('OUTPUT_BYTE_LIMIT')
  close_part();current_part=None
  assert meter.decoded==45634071+1289;typed_scans=[x for x in meter.scans if x['kind']=='typed'];assert len(typed_scans)==731
  keys=[(x['path'],tuple(x['row_groups']))for x in typed_scans];assert len(set(keys))==731 and all(x['complete']for x in typed_scans)
  assert observed==sum(x['rows']for x in closed_parts)and set(pernative)<=namespace and set(perdate)<=set(str(d)for d in calendar)
  for st in cfg['source_parts']:
   p=Path(st['path']);s=p.stat();assert(s.st_size,s.st_mtime_ns)==(st['bytes'],st['mtime_ns'])
  current_alloc,python_peak=tracemalloc.get_traced_memory();tracemalloc.stop();meter.sample()
  assert output_bytes()<=limits['output_bytes_max'];put('actual_io.json',meter.report());put('quality_counts.json',quality);put('coverage.json',{'source_namespace':21052,'calendar_sessions':253,'scaffold_rows':5326156,'observed_rows':observed,'observed_natives':len(pernative),'per_date':dict(sorted(perdate.items())),'per_native':dict(sorted(pernative.items())),'missing_grid_slots':5326156-observed,'membership_filter_applied':False,'endpoint_pool2590_filter':False})
  result={'status':'COMPLETE_SHARED_NAMESPACE2020_INPUT_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'observed_rows':observed,'parts':closed_parts,'source_namespace':21052,'calendar_sessions':253,'physical_decode_rows':meter.decoded,'typed_RG_streams':731,'source_passes':1,'input_file_bytes':meter.bytes,'facts_output_bytes':output_bytes(),'baseline_process_peak':baseline,'total_process_peak':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'observed_RSS_peak':meter.peak,'data_phase_python_tracked_peak':python_peak,'Arrow_peak_allocated':meter.arrow_peak,'Arrow_predata_baseline':arrow_base,'clock':'legacy available_at ->assumed_available_at only; actualsNULL','no_factor_values':True,'no_labels_or_effects':True,'source_stats_before_after_equal':True,'elapsed_seconds':time.monotonic()-start_time}
  put('result.json',result);put('checkpoint.json',{'status':'COMPLETE_SOURCE_STREAM','source_bytes':meter.bytes,'decoded':meter.decoded,'closed_parts':closed_parts});put('exit.json',{'actual_exit':0,'pid':os.getpid()});say({'stage':'COMPLETE','rows':observed,'parts':len(closed_parts),'decoded':meter.decoded,'bytes':meter.bytes,'peak_RSS':meter.peak,'python_peak':python_peak,'exit':0})
 except BaseException as e:
  try:close_part()
  except BaseException:pass
  put('actual_io_failed.json',meter.report());put('failure.json',{'error':repr(e),'traceback':traceback.format_exc(),'auto_restart_allowed':False,'observed_rows_counted':observed,'closed_parts':closed_parts});put('exit.json',{'actual_exit':1,'pid':os.getpid(),'error':repr(e)});say({'stage':'FAILED','error':repr(e),'decoded':meter.decoded,'input_bytes':meter.bytes});raise
 finally:log.close()

if __name__=='__main__':main()

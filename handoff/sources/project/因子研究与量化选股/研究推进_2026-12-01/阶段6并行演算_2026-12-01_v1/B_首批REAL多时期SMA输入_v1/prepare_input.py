"""Controller-authorized one-pass REAL input projection. No indicator calculation."""
from pathlib import Path
from datetime import date,datetime,timezone
from collections import Counter
import argparse,csv,hashlib,importlib.util,io,json,math,os,resource,sys,time
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;NUM=H.parent;RUN=NUM.parent;BOARD=RUN.parent
CTL=BOARD/'中控/新中控接手_2026-12-01'
AUTH_PATH=CTL/'首批真实多时期SMA输入投影中控授权_v1.json'
AUTH_PIN=json.loads((H/'authorization_binding.json').read_text())
ARRAYS=['close','ordinal','field_issue_mask','bar_close_ns','assumed_available_ns','pids']
IDS=[108994,109026,109426]
SIGNALS=[dict(period_id='20201223',period_convention='YYYYMMDD',observation_cutoff='2020-12-23',signal_at='2020-12-24T18:00:00+00:00'),dict(period_id='20201224',period_convention='YYYYMMDD',observation_cutoff='2020-12-24',signal_at='2020-12-28T21:00:00+00:00')]
COLUMNS=['security_id','native_class_id','date','close','field_issue_mask','source_parquet_physical_ordinal','bar_close_at','assumed_available_at','actual_published_at','snapshot_id','source_file_reference','unit_ready','reason']
META_READS=[]
def put(name,obj):
 p=H/name;tmp=p.with_name(p.name+'.tmp');tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n');os.replace(tmp,p)
def pin(p):
 p=Path(p).resolve();return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def checked_metadata(b):
 p=Path(b['path']);assert p.suffix in ['.json','.csv','.py','.yaml','.c'], 'METADATA_ONLY';assert p.stat().st_size<=1024**2
 raw=p.read_bytes();assert len(raw)==b['bytes']and hashlib.sha256(raw).hexdigest()==b['sha256'],'METADATA_PIN_DRIFT';META_READS.append(dict(path=str(p),bytes=len(raw)));return raw

def validate_scope(a,p):
 if a['status']!='CONTROLLER_AUTHORIZE_FIRST_REAL_SUPPLIED_FINITE_INPUT_PREPARATION_ONLY':raise ValueError('PREPARATION_ONLY_CONTROLLER_STATUS')
 if a['source']!=p['source']or a['source']['input_basis']!='fixed snapshot split-adjusted close in USD/snapshot-share, not nominal closeunadj and not wealth'or a['source']['source_id']!='TALIB::SMA'or a['source']['project_version']!='SMA_STABLE_SAME_MATH_v1:SMA_STABLE_SAME_MATH_v1'or a['source']['parameters']!={'optInTimePeriod':30}:raise ValueError('EXACT_SOURCE_PROJECT_PARAMS')
 if a['native_ids']!=IDS or any(type(x)is not int or x<=0 for x in a['native_ids']):raise ValueError('EXACT_NATIVE_CLASS_ID_SET')
 if a['signals']!=SIGNALS:raise ValueError('EXACT_DAILY_SIGNALS')
 if a['projection']!=p['projection']or a['projection']['retain_grid_start']!='2020-01-02'or a['projection']['retain_grid_end']!='2020-12-24'or a['projection']['npz_arrays']!=ARRAYS or a['projection']['columns']!=COLUMNS or a['projection']['output_grid_rows']!=747 or a['projection']['logical_sessions']!=249:raise ValueError('EXACT_SIX_ARRAY_747_SCOPE')
 if a['read_sources']!=p['read_sources']or a['budgets']!=p['budgets']or a['native_ids']!=p['selection']['native_ids']:raise ValueError('APPROVED_PROPOSAL_BINDING')
 if a['budgets']['source_file_bytes']!=44805340 or a['budgets']['logical_read_bytes_max']!=96*1024**2 or a['budgets']['output_input_bytes_max']!=1048576:raise ValueError('EXACT_READ_BUDGET')
 return True

def preflight():
 assert Path(AUTH_PIN['path']).resolve()==AUTH_PATH.resolve(),'TRUSTED_CONTROLLER_AUTH_PATH'
 a=json.loads(checked_metadata(AUTH_PIN));p=json.loads(checked_metadata(a['proposal']));validate_scope(a,p)
 sources=a['read_sources'];receipt=json.loads(checked_metadata(sources['matrix_receipt']));assert receipt['checkpoint']==sources['prepared_matrix']and receipt['pids']==sorted(set(receipt['pids']))and receipt['shape']==[2603,253]
 assert receipt['dates'][0]=='2020-01-02'and receipt['dates'][-1]=='2020-12-31'
 cache=json.loads(checked_metadata(sources['source_cache_manifest']));units=json.loads(checked_metadata(sources['unit_contract']));unitrows=json.loads(checked_metadata(sources['exact_unit_metadata']));pool=json.loads(checked_metadata(sources['pool_schedule']))['historical_pools']
 assert units['raw_values_rescaled_in_this_cache']is False and cache['origin']=='REAL';assert units['availability_model_id']=='legacy-first-strictly-next-XNAS-session-close-v1-assumption'
 calendar=list(csv.DictReader(io.StringIO(checked_metadata(sources['public_calendar']).decode())))
 assert [x['session_date']for x in calendar]==receipt['dates']and len(calendar)==253
 selected=sorted((set(pool['2020-12-23'])&set(pool['2020-12-24'])&set(receipt['pids']))-{107345,108317,108939})[:3];assert selected==IDS
 for d in ['2020-12-23','2020-12-24','2020-12-28']:assert set(IDS)<=set(pool[d])
 um={x['native_security_id']:x for x in unitrows};assert all(x in um for x in IDS)
 for s in SIGNALS:
  row=next(x for x in calendar if x['session_date']==s['observation_cutoff']);assert datetime.fromisoformat(row['assumed_available_at'])==datetime.fromisoformat(s['signal_at'])
 # Actual unchanged Stage5 gate, root formula receipt, field and exact project binding.
 sys.path.insert(0,str(NUM/'B_阶段6统一调用_v3'))
 from api import Registry
 r=Registry();rt=next(x for x in r.routes('TALIB::SMA')if x['project_version']==a['source']['project_version'])
 r.resolve('TALIB::SMA',source_version=r.data['records']['TALIB::SMA']['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'])
 entry=RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';sys.path.insert(0,str(entry.parent));spec=importlib.util.spec_from_file_location('_real_SMA_projection_stage5',entry);m=importlib.util.module_from_spec(spec);sys.modules[spec.name]=m;spec.loader.exec_module(m);rd=m.Stage5Reader();approval=CTL/'阶段5总体中控验收_v1.json';guard=rd.read_for_use('TALIB::SMA','inReal',purpose='stage6_numeric_validation',**rd.guard_identity(),binding={'fields':['stocks.close']},stage5_approval={'path':str(approval),'sha256':pin(approval)['sha256']});assert guard.allowed
 checked_metadata(a['existing_origin_acceptance'])
 source=sources['prepared_matrix'];assert Path(source['path']).resolve()==Path(p['read_sources']['prepared_matrix']['path']).resolve()
 proof=dict(status='PASS_REAL_INPUT_PREP_GUARD_ONLY',origin='REAL',source_id='TALIB::SMA',role='inReal',fields=['stocks.close'],actual_stage5_code=guard.code,stage5_identity=rd.guard_identity(),read_authorization=AUTH_PIN,source_project_version=rt['project_version'],source_version=r.data['records']['TALIB::SMA']['source_version'],params=rt['parameters'],native_ids=IDS,signals=SIGNALS,unit=units['units']['open/high/low/close'],actual_published_at=None,availability_model_id=units['availability_model_id'],source_matrix_hash_or_decode_happened=False,source_original_reads=0,factor_outputs=0,root_input_acceptance='NOT_YET; this is preparation authorization only')
 return a,receipt,cache,units,um,calendar,proof

class CountedBuffer(io.BytesIO):
 def __init__(self,raw,io_stats,cap):super().__init__(raw);self.stats=io_stats;self.cap=cap
 def read(self,size=-1):
  b=super().read(size);self.stats['memory_archive_read_bytes']+=len(b);self.stats['memory_archive_read_calls']+=1
  if self.stats['source_file_read_bytes']+self.stats['memory_archive_read_bytes']>self.cap:raise ValueError('LOGICAL_READ_BUDGET_EXCEEDED')
  return b
 def readinto(self,b):
  value=self.read(len(b));b[:len(value)]=value;return len(value)

def ns(v):
 d=datetime.fromisoformat(v);assert d.tzinfo is not None and d.microsecond==0;return int(d.timestamp())*1000000000

def project(a,receipt,calendar,guard):
 started=H/'started.json'
 with started.open('x')as f:json.dump(dict(stage='BEFORE_MATRIX_OPEN',PID=os.getpid(),at_utc=datetime.now(timezone.utc).isoformat(),authority=AUTH_PIN,code=pin(__file__),guard=guard),f,ensure_ascii=False,indent=2)
 source=a['read_sources']['prepared_matrix'];p=Path(source['path']);before=p.stat();assert before.st_size==source['bytes']==44805340
 stats=dict(source_file_read_bytes=0,source_file_read_calls=0,memory_archive_read_bytes=0,memory_archive_read_calls=0,hash_passes=0,array_projection_passes=0)
 events=[dict(phase='ALL_AUTHORITY_SOURCE_PROJECT_ROLE_FIELD_UNIT_ID_CLOCK_GUARDS_PASSED',at_utc=datetime.now(timezone.utc).isoformat())]
 try:
  events.append(dict(phase='MATRIX_CONTENT_HASH_BEGIN'))
  with p.open('rb')as f:raw=f.read(source['bytes']+1);stats['source_file_read_calls']+=1;stats['source_file_read_bytes']+=len(raw)
  assert len(raw)==source['bytes']and hashlib.sha256(raw).hexdigest()==source['sha256'],'MATRIX_CONTENT_PIN_CHANGED';stats['hash_passes']=1
  events.append(dict(phase='MATRIX_CONTENT_HASH_VERIFIED'))
  with CountedBuffer(raw,stats,a['budgets']['logical_read_bytes_max'])as buffer:
   with np.load(buffer,allow_pickle=False)as archive:
    events.append(dict(phase='SIX_ARRAY_PROJECTION_BEGIN'));arrays={name:archive[name]for name in ARRAYS};stats['array_projection_passes']=1
  assert arrays['pids'].dtype==np.int64 and arrays['pids'].tolist()==receipt['pids']
  expected={'close':np.dtype('float64'),'ordinal':np.dtype('int64'),'field_issue_mask':np.dtype('uint32'),'bar_close_ns':np.dtype('int64'),'assumed_available_ns':np.dtype('int64')}
  for name,typ in expected.items():assert arrays[name].shape==(2603,253)and arrays[name].dtype==typ,(name,arrays[name].shape,str(arrays[name].dtype))
  rows=[receipt['pids'].index(x)for x in IDS];cols=[i for i,d in enumerate(receipt['dates'])if d<='2020-12-24'];assert len(cols)==249
  selected={name:arrays[name][np.ix_(rows,cols)]for name in expected};selected['pids']=np.array(IDS,np.int64)
  cp=H/'selected_projection_checkpoint.npz';np.savez(cp,**selected);assert cp.stat().st_size<=1048576
  after=p.stat();assert(before.st_size,before.st_mtime_ns,before.st_ino)==(after.st_size,after.st_mtime_ns,after.st_ino),'MATRIX_SOURCE_STAT_DRIFT'
  stats['logical_read_bytes']=stats['source_file_read_bytes']+stats['memory_archive_read_bytes'];assert stats['logical_read_bytes']<=a['budgets']['logical_read_bytes_max']
  result=dict(status='ONE_SOURCE_HASH_ONE_SIX_ARRAY_PROJECTION_SAVED',authority=AUTH_PIN,source=source,source_stat_before_after=dict(bytes=before.st_size,mtime_ns=before.st_mtime_ns,inode=before.st_ino,unchanged=True),checkpoint=pin(cp),selected_shape=[3,249],decoded_matrix_slots=658559,decoded_arrays={k:dict(shape=list(v.shape),dtype=str(v.dtype),bytes=v.nbytes)for k,v in arrays.items()},io=stats,events=events,OS_physical_disk_bytes='NOT_MEASURED; counters are actual returned file bytes plus in-memory archive read bytes',source_original_rows=0,old_64_cache_part_body_reads=0,factor_outputs=0)
  put('projection_receipt.json',result);return selected,result
 except BaseException as e:
  put('projection_failure.json',dict(status='FAILED_PRESERVED_NO_AUTOMATIC_MATRIX_RETRY',error=repr(e),io=stats,events=events,checkpoint_exists=(H/'selected_projection_checkpoint.npz').exists(),PID=os.getpid()));raise

def packet(a,receipt,cache,units,um,calendar,selected,projection):
 calendar=[x for x in calendar if x['session_date']<='2020-12-24'];assert len(calendar)==249
 mask=776;rows=[];counts={};nan_policy='Arrow float NaN retained from prepared matrix; not raw sourceNULL. Original raw numeric reason unavailable without separate source lookup, not performed.'
 for i,pid in enumerate(IDS):
  cc=Counter()
  for j,cal in enumerate(calendar):
   day=cal['session_date'];ordinal=int(selected['ordinal'][i,j]);q=int(selected['field_issue_mask'][i,j]);v=float(selected['close'][i,j]);observed=ordinal>=0;bar=ns(cal['close']);at=ns(cal['assumed_available_at']);assert bar<at and datetime.fromisoformat(cal['close']).year==2020
   original_bar=int(selected['bar_close_ns'][i,j]);original_at=int(selected['assumed_available_ns'][i,j])
   if observed:assert original_bar==bar and original_at==at,'OBSERVED_CLOCK_MUST_EQUAL_EXACT_CALENDAR';cc['observed']+=1
   else:assert original_bar==original_at==-1 and q==4294967295 and math.isnan(v),'ABSENT_SENTINELS';cc['absent']+=1
   unit_ready=not um[pid]['explicit_unit_class']and(um[pid]['common_unit_start']is None or day>=um[pid]['common_unit_start'])
   if not observed:reason='ABSENT_PREPARED_MATRIX_SLOT_RAW_REASON_UNRESOLVED'
   elif not unit_ready:reason='COMMON_INPUT_UNIT_RULE_REJECT'
   elif q&mask:reason='PREPARED_SOURCE_CLOSE_QUALITY_MASK_REJECT_RAW_REASON_UNRESOLVED'
   elif not math.isfinite(v)or v<=0:reason='PREPARED_CLOSE_NONFINITE_OR_DOMAIN_FILTERED_RAW_REASON_UNRESOLVED'
   else:reason='VALID_PREPARED_CLOSE'
   cc[reason]+=1;cc['prepared_NaN']+=int(math.isnan(v))
   rows.append(dict(security_id='SHARADAR:'+str(pid),native_class_id=pid,date=date.fromisoformat(day),close=v,field_issue_mask=q,source_parquet_physical_ordinal=ordinal if observed else None,bar_close_at=bar,assumed_available_at=at,actual_published_at=None,snapshot_id=cache['source_snapshot_id'],source_file_reference=cache['source_file_id'],unit_ready=unit_ready,reason=reason))
  counts[str(pid)]=dict(cc)
 assert len(rows)==747 and len({(x['native_class_id'],x['date'])for x in rows})==747
 schema=pa.schema([('security_id',pa.string()),('native_class_id',pa.int64()),('date',pa.date32()),('close',pa.float64()),('field_issue_mask',pa.uint32()),('source_parquet_physical_ordinal',pa.int64()),('bar_close_at',pa.timestamp('ns',tz='UTC')),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('actual_published_at',pa.timestamp('ns',tz='UTC')),('snapshot_id',pa.string()),('source_file_reference',pa.string()),('unit_ready',pa.bool_()),('reason',pa.string())])
 table=pa.Table.from_pylist(rows,schema=schema);p=H/'REAL_daily_close_grid.parquet';pq.write_table(table,p,compression='zstd');assert p.stat().st_size<=a['budgets']['output_input_bytes_max']
 # Full local readback checks every scalar field and finite binary64 value; NaN stays NaN.
 back=pq.read_table(p);assert back.schema==schema and back.num_rows==747
 stored=back.to_pylist();comparisons=0
 for expected,actual in zip(rows,stored):
  for f in COLUMNS:
   x=expected[f];y=actual[f]
   if f in ['bar_close_at','assumed_available_at']:assert int(y.timestamp())*1000000000==x
   elif f=='close':assert math.isnan(x)and math.isnan(y)or not math.isnan(x)and x==y
   else:assert x==y,(f,x,y)
   comparisons+=1
 checks=[]
 for s in SIGNALS:
  day=s['observation_cutoff'];last=[x['session_date']for x in calendar if x['session_date']<=day][-30:];assert len(last)==30
  for pid in IDS:
   rr=[x for x in rows if x['native_class_id']==pid and x['date'].isoformat()in last];assert len(rr)==30
   assert all(x['date'].isoformat()<=day and x['assumed_available_at']<=ns(s['signal_at'])for x in rr)
   checks.append(dict(native_id=pid,period_id=s['period_id'],observation_cutoff=day,signal_at=s['signal_at'],window_units='daily_input_bars',minimum_bars=30,calendar_window_count=30,valid_prepared_close_count=sum(x['reason']=='VALID_PREPARED_CLOSE'for x in rr),reasons=dict(Counter(x['reason']for x in rr)),numeric_SMA_computed=False))
 calp=H/'calendar249.csv'
 with calp.open('w',newline='')as f:w=csv.DictWriter(f,fieldnames=['session_date','open','close','assumed_available_at']);w.writeheader();w.writerows(calendar)
 manifest=dict(schema='REAL_SUPPLIED_FINITE_INPUT_V1',origin='REAL',purpose='INPUT_PREPARATION_AND_INDEPENDENT_INPUT_QA_ONLY',source_id='TALIB::SMA',source_project_version=a['source']['project_version'],parameters=a['source']['parameters'],native_ids=IDS,selection=a['selection'],signals=SIGNALS,input_frequency='daily',score_frequency='daily',period_convention='YYYYMMDD',observation_start='2020-01-02',observation_end='2020-12-24',window_units='daily_input_bars',minimum_bars=30,packet=pin(p),rows=747,columns=COLUMNS,calendar=pin(calp),snapshot_id=cache['source_snapshot_id'],source_file_reference=cache['source_file_id'],price_basis='USD/fixed-snapshot split-adjusted share; no second adjustment; not nominal or wealth',field_quality_mask=mask,actual_published_at=None,assumed_availability_model_id=units['availability_model_id'],availability_semantics='For observed rows source matrix clocks match calendar exactly. For absent virtual slots row clocks are declared calendar model, not source observations; matrix original clock sentinels remain -1 in checkpoint.',NaN_semantics=nan_policy,ordinal_namespace='original frozen source Parquet physical ordinal; not CSV, ticker history or issuer key; null when absent; matrix checkpoint retains -1 sentinel',matrix_source=a['read_sources']['prepared_matrix'],matrix_receipt=a['read_sources']['matrix_receipt'],source_cache_manifest=a['read_sources']['source_cache_manifest'],unit_contract=a['read_sources']['unit_contract'],unit_metadata=a['read_sources']['exact_unit_metadata'],unit_records={str(k):um[k]for k in IDS},qualification=a['read_sources']['pool_schedule'],read_authorization=AUTH_PIN,projection_checkpoint=projection['checkpoint'],counts=counts,clock_and_minimum_history_checks=checks,factor_output_permission='NOT_AUTHORIZED_UNTIL_ROOT_INPUT_AND_REAL_ENTRY_ACCEPTANCE')
 put('real_input_manifest.json',manifest);put('packet_checks.json',dict(status='PASS_INPUT_GRID_ONLY_NOT_FACTOR',full_scalar_comparisons=comparisons,rows=747,keys_unique=True,columns=len(COLUMNS),NaN_not_null_verified=True,packet_float_null_count=back['close'].null_count,counts=counts,window_checks=checks,actual_timestamp_all_NULL=back['actual_published_at'].null_count==747,factor_outputs=0));return manifest

def main():
 parser=argparse.ArgumentParser();parser.add_argument('--execute',action='store_true');parser.add_argument('--resume-postprocess',action='store_true');args=parser.parse_args();start=time.monotonic()
 a,receipt,cache,units,um,calendar,guard=preflight();put('preflight.json',dict(guard=guard,metadata_reads=META_READS,source_matrix_body_reads=0,new_factor_outputs=0))
 if not(args.execute or args.resume_postprocess):print('PREFLIGHT_PASS_MATRIX_BODY0_FACTOR0');return
 if args.execute:
  selected,projection=project(a,receipt,calendar,guard)
 else:
  projection=json.loads((H/'projection_receipt.json').read_text());assert projection['authority']==AUTH_PIN and projection['status']=='ONE_SOURCE_HASH_ONE_SIX_ARRAY_PROJECTION_SAVED';cp=projection['checkpoint'];assert pin(cp['path'])==cp
  with np.load(cp['path'],allow_pickle=False)as z:selected={name:z[name]for name in z.files}
 manifest=packet(a,receipt,cache,units,um,calendar,selected,projection);rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024);assert rss<=a['budgets']['RSS_target_bytes'];put('execution_receipt.json',dict(status='READY_REAL_INPUT747_PENDING_CONTROLLER_INPUT_ACCEPTANCE',PID=os.getpid(),actual_exit=0,command=sys.argv,seconds=time.monotonic()-start,peak_RSS_bytes=rss,platform=sys.platform,packet=manifest['packet'],rows=747,source_matrix_reads=0 if args.resume_postprocess else 1,source_io=projection['io'],new_original_source_reads=0,old64_cache_part_reads=0,new_factor_outputs=0,signal_scoring_or_effects=0,postprocess_only_resume=bool(args.resume_postprocess)));print('REAL_INPUT747_READY_FACTOR_OUTPUT0')
if __name__=='__main__':main()

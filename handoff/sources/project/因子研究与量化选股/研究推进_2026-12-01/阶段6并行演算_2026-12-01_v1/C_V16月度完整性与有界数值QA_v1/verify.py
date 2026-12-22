from pathlib import Path
from fractions import Fraction as F
from datetime import datetime,date
import json,hashlib,sys,os,resource,collections,csv,gzip,bisect,importlib.util,math,gc,time
import pyarrow as pa,pyarrow.parquet as pq
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;A=H.parent/'A_市场历史共享输入_v16';P=H.parent;B=H.parents[2];CTL=B/'中控/新中控接手_2026-12-01';IDS={107345,108317,108939}
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def norm(v):return None if v is None or isinstance(v,float)and not math.isfinite(v)else v
def same(a,b):return norm(a)==norm(b)
def stamp(v):return v.isoformat()if isinstance(v,datetime)else str(v)
def ratio(a,b):return float(F(a)/F(b))-1.0

def main():
 if(H/'complete.json').exists():raise RuntimeError('COMPLETE_NO_REPLAY')
 authpath=CTL/'市场历史V16月度完整性与有界数值独立验收中控派工_v1.json';auth=read(authpath)
 assert auth['status']=='CONTROLLER_AUTHORIZE_C_V16_PRIMARY_COMPLETE_MONTHLY_AND_BOUNDED_BENCHMARK_QA_ONLY'
 for key in ['A_frozen_manifest','C_frozen_metadata_manifest','scope','candidate_files']:assert bind(Path(auth[key]['path']))==auth[key]
 manifest=read(A/'delivery_manifest.json');c=read(A/'contract.json');state=read(A/'production/state.json');candidates=read(Path(auth['candidate_files']['path']))['files']
 prod={x['path']:x for x in manifest['production_files']};assert len(prod)==859
 assert len(candidates)==101 and sum(x['bytes']for x in candidates)==143393062
 for x in candidates:
  p=Path(x['path']);assert prod[str(p)]['bytes']==x['bytes']and prod[str(p)]['sha256']==x['accepted_SHA_in_mutable_state']
 allstat=manifest['production_files']+manifest['metadata_files']
 for x in allstat:assert Path(x['path']).stat().st_size==x['bytes']
 # Pure metadata/code pins first; NOT A.scope_gate, which hashes a targetpool parquet unnecessarily.
 authority=read(Path(c['authority']['path']));assert bind(Path(c['authority']['path']))==c['authority']and authority['native_project_versions']==c['native_project_versions']
 assert c['run_scope']['start']=='1997-12-31'and c['run_scope']['end']=='2020-12-31'and c['run_scope']['score_at']=='2021-01-04T21:00:00+00:00'
 assert c['run_scope']['source_columns']==authority['global_source_limits']['source_columns']
 for x in manifest['metadata_files']:
  if Path(x['path']).suffix=='.py':assert all(bind(Path(x['path']))[k]==x[k]for k in ['path','bytes','sha256'])
 # Actual registered original roles, no price input hash/open before this phase.
 stage=Path(c['stage5_reader']);sys.path.insert(0,str(stage.parent));sp=importlib.util.spec_from_file_location('C_V16_actual_S5',stage);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);reader=m.Stage5Reader();decisions=[]
 for sid,role,fields in c['original_qualifications']:
  decision=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**reader.guard_identity(),binding={'fields':fields},stage5_approval=c['stage5_approval']);assert decision.allowed;decisions.append(dict(source_id=sid,role=role,fields=fields,code=decision.code))
 save('guard_before_body.json',dict(at_utc=datetime.now().astimezone().isoformat(),rootQA=bind(authpath),decisions=decisions,adopted_versions=c['native_project_versions'],candidate_body_hashes_or_reads_before_guard=0,A_scope_gate_not_called='containsunneededtargetpoolparquethash; exactrootQA+actualroles+adoptionmetadata enforced directly'))
 old=P/'A_共享价格计算组_v2/shared_OHLCV_cache_v1/OHLCV_grid_REAL.parquet'
 oldpin=dict(path=str(old),bytes=286372,sha256='18c4bc6a6146eb0a799db399a0fd1ad3da07192fc7babb2598db970f808f2dae')
 oldmanifest=read(old.parent/'input_manifest.json')
 # Pin is the already accepted packet above; no body looked up for its SHA.
 cm=read(P/'C_全命名空间2020共享行情缓存_v1/input_manifest.json');extra=next(x for x in cm['parts']if Path(x['path']).stem.endswith('_17'))
 pins={x['path']:dict(path=x['path'],bytes=x['bytes'],sha256=x['accepted_SHA_in_mutable_state'])for x in candidates};pins[str(old)]=oldpin;pins[extra['path']]=dict(path=extra['path'],bytes=extra['bytes'],sha256=extra['sha256'])
 assert sum(x['bytes']for x in pins.values())<=auth['fixed_budgets']['total_actual_IO_bytes_cap']
 save('execution_contract.json',dict(rootQA=bind(authpath),exact_payloads=list(pins.values()),total_payload_bytes=sum(x['bytes']for x in pins.values()),max_IO=201326592,batch4096=True,threads=2,source_original_reads=0,metadata_code_bindings=[bind(A/n)for n in ['contract.json','input_kernel.py','production/state.json','delivery_manifest.json']]))
 ledger=read(H/'read_ledger.json')if(H/'read_ledger.json').exists()else {'files':{},'actual_payload_bytes':0}
 save('started.json',dict(PID=os.getpid(),time=datetime.now().astimezone().isoformat(),resume=bool(ledger['files'])))
 pa.set_cpu_count(2);pa.set_io_thread_count(2);max_arrow=0;checkpoint_dir=H/'buffers';checkpoint_dir.mkdir(exist_ok=True)
 def buffered(path):
  nonlocal max_arrow
  p=Path(path);ref=pins[str(p)];cp=checkpoint_dir/(hashlib.sha256(str(p).encode()).hexdigest()[:20]+'.parquet')
  if str(p)in ledger['files']:
   rec=ledger['files'][str(p)];assert rec['status']=='COMMITTED_BUFFER'and cp.exists(),'UNCOMMITTED_READ_NO_AUTOMATIC_REOPEN';data=cp.read_bytes()
  else:
   assert ledger['actual_payload_bytes']+ref['bytes']<=201326592
   ledger['files'][str(p)]=dict(status='READ_STARTED',bytes=ref['bytes']);save('read_ledger.json',ledger)
   data=p.read_bytes();ledger['actual_payload_bytes']+=len(data)
   assert len(data)==ref['bytes']and hashlib.sha256(data).hexdigest()==ref['sha256'];cp.write_bytes(data)
   ledger['files'][str(p)]=dict(status='COMMITTED_BUFFER',bytes=len(data),sha256=ref['sha256'],checkpoint=str(cp),original_disk_opens=1);save('read_ledger.json',ledger)
  assert len(data)==ref['bytes']and hashlib.sha256(data).hexdigest()==ref['sha256'];max_arrow=max(max_arrow,pa.total_allocated_bytes());return data,pq.ParquetFile(pa.BufferReader(data))
 with gzip.open(Path(c['calendar']['path']),'rt')as f:cal=list(csv.DictReader(f))
 days=[x['session_date']for x in cal];close=[datetime.fromisoformat(x['close'])for x in cal];ix={d:i for i,d in enumerate(days)};endmonth={d[:7]:d for d in days};score=datetime.fromisoformat(c['run_scope']['score_at'])
 def expected_at(day):
  i=bisect.bisect_right(days,day);return close[i]if i<len(close)else None
 indexpath=Path(next(x['path']for x in c['small_input_pins']if x['path'].endswith('security_index.csv')))
 with indexpath.open()as f:index={int(x['permaticker']):x for x in csv.DictReader(f)}
 monthly_counts=collections.Counter();allnative=set();origins=[];monthly_small={};unready=[];sumdaily=0;totalmonthly=0
 for ref in sorted([x for x in candidates if x['kind']=='monthly'],key=lambda x:x['bucket']):
  data,pf=buffered(ref['path']);lastkey=None;prev=None;count=0;origin=None
  for batch in pf.iter_batches(batch_size=4096,use_threads=False):
   for r in batch.to_pylist():
    pid=r['permaticker'];mo=r['month'];key=(pid,mo);assert lastkey is None or key>lastkey;assert pid%64==ref['bucket'];assert '1997-12'<=mo<='2020-12'and r['source_observed_month_row']and r['source_daily_rows']>0
    first=str(r['first_observed_date']);last=str(r['last_observed_date']);assert first[:7]==last[:7]==mo and first<=last<='2020-12-31'
    if prev is None or prev['permaticker']!=pid:
     assert pid not in allnative;allnative.add(pid);count=0;origin=first;assert origin==index[pid]['source_min_date'];origins.append(dict(native=pid,origin=origin,censored=origin=='1997-12-31'));previous=None
    else:previous=prev
    count+=1;assert r['vendor_observed_month_count']==count and str(r['vendor_history_origin'])==origin and r['vendor_left_censored']==(origin=='1997-12-31')
    assert r['last_price_is_calendar_final_session']==(last==endmonth[mo]);at=r['assumed_available_at'];assert at==expected_at(last)and at<=score
    ready=at is not None and at<=score and at==expected_at(last);field=(r['endpoint_field_issue_mask']&800)==0;pos=norm(r['last_observed_closeadj'])is not None and r['last_observed_closeadj']>0
    if previous is None:status=1
    else:
     oldy,oldm=map(int,previous['month'].split('-'));newy,newm=map(int,mo.split('-'));consecutive=(newy*12+newm)-(oldy*12+oldm)==1
     pfield=not(previous['endpoint_field_issue_mask']&800);ppos=norm(previous['last_observed_closeadj'])is not None and previous['last_observed_closeadj']>0;pat=previous['assumed_available_at'];pready=pat is not None and pat<=score and pat==expected_at(str(previous['last_observed_date']))
     status=2 if not consecutive else 3 if not field else 4 if not pfield else 5 if not ready or not pready else 6 if not pos or not ppos else 0
    expected=ratio(r['last_observed_closeadj'],previous['last_observed_closeadj'])if status==0 else None
    assert r['monthly_return_status']==status and same(r['monthly_price_index_return_last_observed'],expected),(pid,mo,'return')
    nominal=norm(r['last_observed_closeunadj']);nready=nominal is not None and nominal>0 and not(r['endpoint_field_issue_mask']&832)and ready;assert r['nominal_price_quality_ready']==nready
    if not nready:unready.append(dict(native=pid,month=mo,source_id=r['endpoint_source_row_id'],physical=r['endpoint_typed_bucket_physical_ordinal'],mask=r['endpoint_field_issue_mask'],status='UNPROVEN_SOURCE_NULL_NO_FAM_RELEASE'))
    if pid in IDS:monthly_small[pid,mo]=r
    totalmonthly+=1;sumdaily+=r['source_daily_rows'];monthly_counts[str(status)]+=1;prev=r;lastkey=key
   assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=536870912,'RSS_LIMIT';assert pa.total_allocated_bytes()+len(data)<134217728,'ACTIVE_BUFFER_LIMIT'
  save('monthly_progress.json',dict(bucket=ref['bucket'],rows=totalmonthly,source_daily_rows=sumdaily));print('MONTHLY_BUCKET',ref['bucket'],'ROWS',totalmonthly,flush=True)if ref['bucket']%16==0 else None
  del data,pf;gc.collect()
 assert totalmonthly==1723735 and sumdaily==35797987 and len(allnative)==16969
 save('monthly_complete.json',dict(status='PASS_FULL_MONTHLY',rows=totalmonthly,source_daily_sum=sumdaily,natives=len(allnative),return_status=dict(monthly_counts),origins=origins,unproven_nominal_endpoints=unready,all_keys_unique_sorted=True,all_month_returns_independent=True))
 # Read only whitelisted committed source copies, preserving actualArrowNone for NULL proof.
 source={};extra_source={};source_rowcounts=0
 for ref in [x for x in candidates if x['kind']=='source_copy']:
  data,pf=buffered(ref['path'])
  for batch in pf.iter_batches(batch_size=4096,use_threads=False):
   for r in batch.to_pylist():
    source_rowcounts+=1;pid=r['permaticker'];day=str(r['date']);assert day<='2020-12-31'
    if pid in IDS:assert(pid,day)not in source;source[pid,day]=r
    if ref['bucket']==17 and day.startswith('2020-'):extra_source[pid,day]=r
  del data,pf;gc.collect()
 # Dailyfixed3 only; each candidate file is read once, no all35m claim.
 daily_checks=0
 for ref in [x for x in candidates if x['kind']=='daily']:
  data,pf=buffered(ref['path']);previous={}
  for batch in pf.iter_batches(batch_size=4096,use_threads=False):
   for r in batch.to_pylist():
    pid=r['permaticker']
    if pid not in IDS:continue
    day=str(r['date']);raw=source[pid,day];prev=previous.get(pid);status=1
    if prev is not None:
     prevraw=source[pid,prev];status=0
     if day not in ix or prev not in ix or ix[day]!=ix[prev]+1:status=2
     elif raw['field_issue_mask']&800:status=3
     elif prevraw['field_issue_mask']&800:status=4
     elif raw['available_at']!=expected_at(day)or prevraw['available_at']!=expected_at(prev)or raw['available_at']>score or prevraw['available_at']>score:status=5
     elif norm(raw['closeadj'])is None or norm(prevraw['closeadj'])is None or raw['closeadj']<=0 or prevraw['closeadj']<=0:status=6
     expected=ratio(raw['closeadj'],prevraw['closeadj'])if status==0 else None
     assert r['previous_source_row_id']==prevraw['source_row_id']
    else:expected=None;assert r['previous_source_row_id']is None
    assert r['source_row_id']==raw['source_row_id']and r['typed_bucket_physical_ordinal']==raw['typed_bucket_physical_ordinal']and r['field_issue_mask']==raw['field_issue_mask']and r['assumed_available_at']==raw['available_at']
    assert r['return_status']==status and same(r['price_index_return'],expected)
    daily_checks+=1;previous[pid]=day
  del data,pf;gc.collect()
 # Compare1766 actual observations and all17367 oldcalendar slots, references singlebuffer.
 data,pf=buffered(old);oldobserved=0;oldslots=0
 for batch in pf.iter_batches(batch_size=4096,use_threads=False):
  for r in batch.to_pylist():
   pid=r['native_security_id'];day=str(r['session_date'])[:10];oldslots+=1;raw=source.get((pid,day))
   if not r['source_observation_present']:assert raw is None;continue
   assert raw is not None
   for field in ['closeadj','closeunadj']:assert same(raw[field],r[field])
   assert raw['source_row_id']==r['parquet_physical_ordinal']and raw['field_issue_mask']==r['field_issue_mask']and raw['available_at']==r['assumed_available_at'];oldobserved+=1
 del data,pf;gc.collect();assert oldobserved==1766 and oldslots==17367
 # Extra independent accepted2020bucket17, not producer's already-readbucket11.
 data,pf=buffered(extra['path']);extra_keys=set();extra_count=0
 for batch in pf.iter_batches(batch_size=4096,use_threads=False):
  for r in batch.to_pylist():
   key=(r['native_security_id'],str(r['date'])[:10]);extra_keys.add(key);raw=extra_source[key]
   assert raw['source_row_id']==r['parquet_physical_ordinal']and same(raw['closeadj'],r['closeadj'])and raw['field_issue_mask']==r['field_issue_mask']and raw['available_at']==r['assumed_available_at'];extra_count+=1
 assert len(extra_keys)==len(extra_source)==extra_count
 # Scalar source->monthly last and sourcepresence/count forfixed3.
 grouped=collections.defaultdict(list)
 for(pid,day),r in source.items():grouped[pid,day[:7]].append(r)
 for key,rr in grouped.items():
  rr.sort(key=lambda r:r['date']);mrow=monthly_small[key];last=rr[-1]
  assert len(rr)==mrow['source_daily_rows']and rr[0]['date']==mrow['first_observed_date']and last['date']==mrow['last_observed_date']
  assert last['source_row_id']==mrow['endpoint_source_row_id']and last['typed_bucket_physical_ordinal']==mrow['endpoint_typed_bucket_physical_ordinal']
  assert same(last['closeadj'],mrow['last_observed_closeadj'])and same(last['closeunadj'],mrow['last_observed_closeunadj'])
 assert len(grouped)==len(monthly_small)
 result=dict(status='PASS_COMPLETE_MONTHLY_AND_SCOPED_BENCHMARK_INPUT_QA_PENDING_CONTROLLER',PID=os.getpid(),monthly_rows=totalmonthly,source_daily_sum=sumdaily,global_monthly_native_keys=len(allnative),daily_fixed3_checks=daily_checks,old_actual_observations=oldobserved,old_calendar_slots=oldslots,extra_C2020bucket=17,extra_rows=extra_count,fixed3_monthly_rows=len(grouped),unproven_nominal_endpoints=unready,source_original_RG_reads=0,candidate_disk_opens=101,total_tracked_payload_bytes=ledger['actual_payload_bytes'],RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,max_arrow_allocation_recorded=max_arrow,not_verified='all35,797,987dailykeys/numericalreturns; exactpricewealth/CRSP/IPO/PIT',no_factor_qcut_tail_regression=True)
 assert result['RSS_bytes']<=536870912 and ledger['actual_payload_bytes']<=201326592
 for x in manifest['production_files']+manifest['metadata_files']:assert Path(x['path']).stat().st_size==x['bytes']
 save('complete.json',result);print(json.dumps({k:v for k,v in result.items()if k!='unproven_nominal_endpoints'},ensure_ascii=False),flush=True)
if __name__=='__main__':main()

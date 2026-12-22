"""Beta-specific independent streaming consumer; never imports D/A18 mathematics."""
from pathlib import Path
from datetime import datetime,date
from collections import Counter,defaultdict
from fractions import Fraction
import json,hashlib,struct,math,time,sys,signal,gc
from qa_runtime import StopQA,put,read_pin,sample_memory,canonical

def oracle_module(pin):
 import importlib.util
 p=Path(pin['path']);read_pin(pin);sp=importlib.util.spec_from_file_location('_c_independent_beta_frozen_math',p);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);return m

def clocks_from_calendar(rows,months,decision):
 sessions=sorted((date.fromisoformat(r['session_date']),datetime.fromisoformat(r['close']))for r in rows)
 if len({d for d,c in sessions})!=len(sessions)or any(c.tzinfo is None for d,c in sessions):raise StopQA('CALENDAR_SCHEMA')
 result={}
 for month in months:
  choices=[c for d,c in sessions if d.strftime('%Y-%m')>month]
  if not choices or choices[0]>decision:raise StopQA('REFERENCE_CLOCK_AFTER_DECISION')
  result[month]=choices[0]
 return result

def run_answers(w,root,meter,config,calendar,maths,boundary):
 import pyarrow as pa,pyarrow.parquet as pq
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 root=Path(root);vectors=root/'vectors';vectors.mkdir(exist_ok=True);vector_storage=sum(f.stat().st_size for f in vectors.glob('*.bin'));answers=root/'answers';answers.mkdir(exist_ok=True)
 files=sorted((q for q in w['files']if q['domain']=='D_LOSSLESS_DAILY_PROJECTION'),key=lambda q:(q['bucket'],q['source_RG']))
 history=sorted((q for q in w['files']if q['domain']=='ACCEPTED_LAST120_MONTHLY'),key=lambda q:q['bucket'])
 targets_pin=next(q for q in w['files']if q['domain']=='ACCEPTED_TARGET_KEYS_ONLY_NOT_AGE_VALUES')
 months=sorted({p['month']for q in files for p in q['partitions']})
 if '__UNKNOWN_MONTH__'in months:raise StopQA('UNKNOWN_DATE_PARTITION_REQUIRES_EXPLICIT_HELD_HANDLING')
 clocks=clocks_from_calendar(calendar,months,datetime.fromisoformat(config['decision']))
 if len(files)!=config['source_files']or len(history)!=config['monthly_files']:raise StopQA('SCOPE_FILE_COUNTS')
 # Only a complete projection-stage checkpoint can resume without rebuilding
 # cross-file duplicate key sets. Partial projection is intentionally HOLD.
 if boundary.done and 'projection_complete'not in boundary.done:raise StopQA('PARTIAL_PROJECTION_REQUIRES_EXPLICIT_RECOVERY_PLAN_NO_D_REOPEN')
 if 'projection_complete'not in boundary.done:
  boundary.begin('projection_complete');summary={m:dict(rows=0,valid=0,held=0,reasons={},classes=[],latest=None,locators=[],locator_hash=None)for m in months};counters={m:Counter()for m in months};classsets={m:set()for m in months};hashes={m:hashlib.sha256()for m in months};namespace=set();global_keys={};bitmap_bytes=0;locator_count=0;origin=date.fromisoformat(months[0]+'-01');bucket=None;ordinal_end=0;census=[]
  for i,q in enumerate(files):
   if q['bucket']!=bucket:
    bucket=q['bucket'];ordinal_end=0
   ref=q['source_reference']['RG'];n=q['rows'];start=ref['file_row_start']
   if start!=ordinal_end or q['source_RG']!=ref['row_group']:raise StopQA('SOURCE_RG_PREFIX_GAP')
   raw=read_pin(q);pf=pq.ParquetFile(pa.BufferReader(raw));expected=config['daily_schema']
   if {f.name:str(f.type)for f in pf.schema_arrow}!=expected or pf.metadata.num_rows!=n:raise StopQA('DAILY_SCHEMA_OR_COUNT')
   seen=bytearray((n+7)//8);count=0;perfile=Counter()
   for batch in pf.iter_batches(batch_size=4096,use_threads=False):
    sample_memory(config['RSS'],batch.nbytes+bitmap_bytes+len(global_keys)*128+sum(sys.getsizeof(v)+len(v)*28 for v in classsets.values())+locator_count*320)
    grouped=defaultdict(list)
    for r in batch.to_pylist():
     native=r['permaticker'];d=r['date'];o=r['v16_file_ordinal']
     if type(native)is not int or type(o)is not int or d is None or not start<=o<start+n:raise StopQA('INVALID_NATIVE_DATE_ORDINAL')
     j=o-start
     if seen[j//8]&(1<<(j%8)):raise StopQA('DUPLICATE_PHYSICAL_ORDINAL')
     seen[j//8]|=1<<(j%8);day=(d-origin).days
     if day<0:raise StopQA('DATE_BEFORE_DECLARED_RANGE')
     old=global_keys.get(native,0);bit=1<<day
     if old&bit:raise StopQA('DUPLICATE_CLASS_DATE_GLOBAL')
     new=old|bit;global_keys[native]=new;bitmap_bytes+=sys.getsizeof(new)-(sys.getsizeof(old)if old else 0);namespace.add(native);month=d.strftime('%Y-%m')
     if month not in summary:raise StopQA('UNDECLARED_MONTH')
     state,reason=maths.classify(r['price_index_return'],r['return_status'],r['field_issue_mask'],r['assumed_available_at'],clocks[month]);s=summary[month];s['rows']+=1;counters[month][state+':'+reason]+=1;classsets[month].add(native);count+=1;perfile[month]+=1
     # Full row/classification + native locator digest, all excluded rows retained.
     digest=canonical(dict(row=r,bucket=bucket,state=state,reason=reason)).encode();hashes[month].update(len(digest).to_bytes(4,'little')+digest)
     if state=='VALID':
      grouped[month].append(r['price_index_return']);s['valid']+=1;at=r['assumed_available_at'].isoformat();s['latest']=max(s['latest'],at)if s['latest']else at
     elif state=='HELD':s['held']+=1
    for month,vals in grouped.items():
     payload=struct.pack('<'+'d'*len(vals),*vals)
     if vector_storage+len(payload)>config.get('spill_storage',536870912):raise StopQA('VECTOR_STORAGE_CAP')
     vector_storage+=len(payload);dest=vectors/(month+'.bin');meter.charge('payload',len(payload),dest,'spill_write')
     with dest.open('ab')as f:f.write(payload)
   expected_partition=Counter({z['month']:z['rows']for z in q['partitions']})
   if count!=n or perfile!=expected_partition:raise StopQA('PARTITION_BODY_OR_ROW_CENSUS')
   for z in q['partitions']:
    summary[z['month']]['locators'].append(dict(key=q['key'],bucket=bucket,**z));locator_count+=1
   census.append(dict(key=q['key'],rows=n,ordinal_start=start,ordinal_end=start+n,sha256=q['sha256']));ordinal_end=start+n
   print('C_QA_PROJECTED',i+1,len(files),sum(s['rows']for s in summary.values()),flush=True)
   del pf,raw
  if sum(s['rows']for s in summary.values())!=config['daily_rows']or len(namespace)!=config['namespace']:raise StopQA('FULL_REFERENCE_CENSUS')
  for m,s in summary.items():s['reasons']=dict(counters[m]);s['classes']=len(classsets[m]);s['locator_hash']=hashes[m].hexdigest()
  put(root/'projection_summary.json',dict(months=summary,census=census,rows=config['daily_rows'],classes=len(namespace)),meter);boundary.commit('projection_complete')
  # No tail/target stage retains projection-only class sets or duplicate bitmaps.
  del classsets,counters,hashes,global_keys,namespace,census,batch,grouped,perfile,seen
  gc.collect();sample_memory(config['RSS'])
 else:summary=json.loads((root/'projection_summary.json').read_bytes())['months']
 tails={}
 for month,s in sorted(summary.items()):
  stage='tail_'+month;dest=answers/(stage+'.json')
  if not boundary.begin(stage):tails[month]=json.loads(dest.read_bytes());continue
  t0=time.monotonic();oldtimer=signal.getitimer(signal.ITIMER_REAL)if config.get('hard_month_timer')else(0,0)
  if config.get('hard_month_timer'):signal.setitimer(signal.ITIMER_REAL,min(oldtimer[0]or config['permonth_seconds'],config['permonth_seconds']))
  base=dict(month=month,population_rows=s['rows'],population_classes=s['classes'],valid_rows=s['valid'],held_rows=s['held'],reason_counts=s['reasons'],reference_assumed_at=clocks[month].isoformat(),latest_valid_assumed_at=s['latest'],locator_partitions=s['locators'],locator_classification_hash=s['locator_hash'],actual_available_at=None,actual_published_at=None)
  if s['held']:z=dict(status='HELD_REFERENCE_MONTH',value=None)
  elif not s['valid']:z=dict(status='NATIVE_EMPTY_AFTER_QUALITY_FILTER',value=None)
  else:
   data=(vectors/(month+'.bin')).read_bytes()
   if len(data)!=s['valid']*8:raise StopQA('VECTOR_COUNT_OR_TRUNCATION')
   vals=[x[0]for x in struct.iter_unpack('<d',data)];z=maths.certified_tail(vals,120)
   if z['value']is not None and not z['binary64_certified']:z=maths.certified_tail(vals,160)
   if z['value']is not None and not z['binary64_certified']:raise StopQA('TAIL_BINARY64_ROUNDING_UNCERTIFIED')
   z={k:str(v)if isinstance(v,Fraction)else v for k,v in z.items()};del vals,data
  if config.get('hard_month_timer'):signal.setitimer(signal.ITIMER_REAL,max(.001,oldtimer[0]-(time.monotonic()-t0)))
  if time.monotonic()-t0>config['permonth_seconds']:raise StopQA('TAIL_MONTH_CPU_LIMIT')
  base.update(z);put(dest,base,meter);tails[month]=base;boundary.commit(stage);sample_memory(config['RSS']);print('C_QA_TAIL',month,base['status'],flush=True)
 # All independent reference answers exist before target/producer result access.
 put(root/'TAIL_ANSWERS_READY.json',dict(months=len(tails),definition=config['project_version'],producer_result_opens=0),meter)
 if not boundary.begin('monthly_complete'):
  compact=json.loads((root/'monthly_compact.json').read_bytes());targets=set(compact['targets']);by={int(k):v for k,v in compact['by'].items()}
 else:
  target_rows=json.loads(read_pin(targets_pin));targets={r['permaticker']for r in target_rows}
  if len(targets)!=config['targets']or len(target_rows)!=config['targets']:raise StopQA('TARGET_KEYSET')
  by=defaultdict(list);n=0;seen=set()
  for q in history:
   raw=read_pin(q);pf=pq.ParquetFile(pa.BufferReader(raw))
   if [(f.name,str(f.type))for f in pf.schema_arrow]!=[tuple(x)for x in config['monthly_schema']]:raise StopQA('MONTHLY_SCHEMA')
   for batch in pf.iter_batches(batch_size=4096,use_threads=False):
    for r in batch.to_pylist():
     key=(r['permaticker'],r['month'])
     if key in seen or r['permaticker']not in targets:raise StopQA('MONTHLY_DUP_OR_UNDECLARED_TARGET')
     seen.add(key);n+=1;by[r['permaticker']].append({k:r[k]for k in ['month','monthly_price_index_return_last_observed','monthly_return_status','endpoint_field_issue_mask','assumed_available_at','v16_bucket','v16_file_ordinal']})
   sample_memory(config['RSS'],n*700);del pf,raw
  if n!=config['monthly_rows'] or set(by)!=targets:raise StopQA('MONTHLY_CENSUS')
  put(root/'monthly_compact.json',dict(targets=sorted(targets),by=by),meter);boundary.commit('monthly_complete')
  del seen,target_rows;gc.collect()
 if not boundary.begin('beta_complete'):return json.loads((root/'INDEPENDENT_ANSWERS_READY.json').read_bytes())
 outputs=[]
 for native in sorted(targets):
  h=sorted(by[native],key=lambda r:r['month']);labels=[r['month']for r in h]
  if labels!=sorted(set(labels))or len(h)>120:raise StopQA('OBSERVED_ROW_ORDER')
  detail=[];pairs=[];required=[]
  for r in h:
   month=r['month'];clock=clocks.get(month);at=r['assumed_available_at'];at=datetime.fromisoformat(at)if isinstance(at,str)else at
   ys,yr=('HELD','NO_OWN_MONTH_REFERENCE_CLOCK')if clock is None else maths.classify(r['monthly_price_index_return_last_observed'],r['monthly_return_status'],r['endpoint_field_issue_mask'],at,clock,False)
   t=tails.get(month);xs='VALID'if t and t['status'].startswith('FINITE_')else'KNOWN_EXCLUDED'if t and t['status']=='NATIVE_EMPTY_AFTER_QUALITY_FILTER'else'HELD';xr=t['status']if t else'NO_MARKET_MONTH'
   x=t.get('certified_binary64')if xs=='VALID'else None;y=r['monthly_price_index_return_last_observed']if ys=='VALID'else None
   pairs.append(dict(x=x,y=y,xs=xs,ys=ys));detail.append(dict(month=month,y_state=ys,y_reason=yr,x_state=xs,x_reason=xr,locator=dict(bucket=r['v16_bucket'],file_ordinal=r['v16_file_ordinal'])))
   if clock:required.append(clock)
  z=maths.beta(pairs)if h[-1]['month']==config['target_month']else dict(status='NO_OBSERVED_TARGET_MONTH',observed=len(h),pairs=None,value=None)
  out=dict(permaticker=native,source_id=config['source_id'],definition_version=config['project_version'],month=config['target_month'],decision_at=config['decision'],value=z['value'],status=z['status'],window_observed_rows=z['observed'],pairs=z['pairs'],window_details=detail,latest_required_assumed_at=max(required).isoformat()if required else None,actual_available_at=None,actual_published_at=None)
  if z.get('exact')is not None:out.update(exact_beta=str(z['exact']),intercept=float(z['intercept']))
  outputs.append(out)
 put(answers/'Beta_all_targets.json',outputs,meter);ready=put(root/'INDEPENDENT_ANSWERS_READY.json',dict(status='INDEPENDENT_ANSWERS_FROZEN_PRODUCER_RESULTS_NOT_OPENED',targets=len(outputs),tail_months=len(tails),producer_result_reads=0),meter);boundary.commit('beta_complete');return ready

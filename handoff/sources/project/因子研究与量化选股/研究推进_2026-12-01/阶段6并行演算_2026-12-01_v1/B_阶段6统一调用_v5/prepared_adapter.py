"""First scoped adapter in the existing API: artificial SMA contexts only.
No new formula, data cleaner or catalogue. Other scoped families fail explicitly.
"""
from pathlib import Path
from datetime import date,datetime
from dataclasses import asdict
import hashlib,json,os,time,resource
from api import checked,canonical,types,H,FROZEN
COLUMNS=['security_id','date','close','quality','observed','actual_available_at','assumed_available_at','source_ordinal','snapshot_id']
SCOPE_KEYS={'version','origin','security_ids','observation_start','observation_end','signal_schedule','input_frequency','score_frequency','warmup','price_basis','unit','clock_model_id','pool_binding'}
CALL_KEYS={'source_id','source_version','route_id','project_version','input_basis','parameters','variant_key','purpose'}
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put_atomic(p,obj):
 p=Path(p);tmp=p.with_name(p.name+'.tmp');tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n');os.replace(tmp,p)
def aware(v):
 d=datetime.fromisoformat(v)
 if d.tzinfo is None or d.utcoffset()is None:raise ValueError('AWARE_CLOCK_REQUIRED')
 return d

def validate_metadata(calls,scope,binding,execution,registry):
 if set(scope)!=SCOPE_KEYS:raise ValueError('EXACT_SCOPE_KEYS')
 if scope['origin']!='ARTIFICIAL':raise ValueError('REAL_SCOPED_INPUT_REQUIRES_SEPARATE_ACCEPTED_INPUT_SCOPE')
 if scope['version']!='ARTIFICIAL_SCOPED_CONTEXT_V1':raise ValueError('SCOPED_VERSION_UNSUPPORTED')
 ids=scope['security_ids']
 if not ids or len(ids)!=len(set(ids))or any(not s.startswith('ARTIFICIAL:')for s in ids):raise ValueError('UNIQUE_ARTIFICIAL_IDENTITIES')
 if scope['input_frequency']!='daily'or scope['score_frequency']!='monthly'or scope['price_basis']!='SNAPSHOT_SPLIT_ADJUSTED_CLOSE'or scope['unit']!='USD_PER_SNAPSHOT_SPLIT_SHARE':raise ValueError('INPUT_FREQUENCY_BASIS_UNIT_MISMATCH')
 if scope['clock_model_id']!='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE'or scope['pool_binding']is not None:raise ValueError('ARTIFICIAL_CLOCK_OR_POOL_MISMATCH')
 policies=[dict(mode='FINITE_WINDOW',window_units='input_bars',seed_start=None,missing_policy='STRICT_WINDOW_NO_COMPRESSION'),dict(mode='STRICT_PREFIX',window_units='input_bars',seed_start='2018-01-02',missing_policy='PREFIX_GAP_HOLDS_NO_RESET')]
 if scope['warmup']not in policies:raise ValueError('EXACT_WINDOW_OR_PREFIX_POLICY')
 if scope['warmup']['mode']=='STRICT_PREFIX'and scope['observation_start']!=scope['warmup']['seed_start']:raise ValueError('EXACT_SEED_START')
 start=date.fromisoformat(scope['observation_start']);end=date.fromisoformat(scope['observation_end']);assert start<=end
 schedules=scope['signal_schedule'];keys=[];clocks=[]
 for s in schedules:
  if set(s)!={'period_id','observation_cutoff','signal_at'}:raise ValueError('EXACT_SIGNAL_KEYS')
  cutoff=date.fromisoformat(s['observation_cutoff']);signal=aware(s['signal_at']);assert start<=cutoff<=end and cutoff<signal.date()
  keys.append(s['period_id']);clocks.append(signal)
 if not schedules or len(keys)!=len(set(keys))or len(clocks)!=len(set(clocks)):raise ValueError('UNIQUE_PERIOD_AND_CLOCK')
 if clocks!=sorted(clocks):raise ValueError('ORDERED_SIGNAL_SCHEDULE')
 routes=[];seen=set()
 for c in calls:
  if set(c)!=CALL_KEYS:raise ValueError('EXACT_CALL_FIELDS_REQUIRED')
  clean=registry.call(**{k:c[k]for k in CALL_KEYS-{'route_id'}})
  if clean!=c or c['route_id']in seen:raise ValueError('EXACT_UNIQUE_CALL_REQUIRED')
  seen.add(c['route_id']);r=registry.resolve(**{k:c[k]for k in CALL_KEYS-{'route_id','purpose'}})
  if not(c['source_id']=='TALIB::SMA'and r['project_version']=='SMA_STABLE_SAME_MATH_v1:SMA_STABLE_SAME_MATH_v1'and scope['warmup']['mode']=='FINITE_WINDOW'or c['source_id']=='TALIB::EMA'and r['project_version']=='PROJECT_STATE_SEED20180102_DAILY_v1'and scope['warmup']['mode']=='STRICT_PREFIX'):raise NotImplementedError('SCOPED_FAMILY_NOT_YET_ADAPTED_FIXED_LANE_REMAINS_AVAILABLE')
  routes.append(dict(r,_sid=c['source_id'],_source_version=c['source_version'],_input_manifest_sha256=binding['sha256']))
 if not routes:raise ValueError('CALLS_REQUIRED')
 if set(binding)!={'path','bytes','sha256'}or binding['bytes']>65536:raise ValueError('BOUNDED_METADATA_BINDING')
 m=json.loads(checked(binding).read_text())
 if set(m)!={'schema','origin','snapshot_id','scope','columns','rows','payload','calendar'}or m['schema']!='SUPPLIED_PREPARED_INPUT_V1'or m['origin']!='ARTIFICIAL'or m['scope']!=scope or m['columns']!=COLUMNS:raise ValueError('EXACT_PREPARED_MANIFEST_REQUIRED')
 if type(m['rows'])is not int or not 0<m['rows']<=4096:raise ValueError('ARTIFICIAL_ROW_BUDGET')
 p=m['payload']
 if set(p)!={'path','bytes','sha256'}or type(p['bytes'])is not int or not 0<p['bytes']<=1048576:raise ValueError('ARTIFICIAL_BYTE_BUDGET')
 if not Path(p['path']).resolve().is_relative_to(H.resolve()):raise ValueError('OWN_ARTIFICIAL_PAYLOAD_ONLY')
 days=[]
 for x in m['calendar']:
  if set(x)!={'date','bar_close_at','assumed_available_at'}:raise ValueError('CALENDAR_SCHEMA')
  d=date.fromisoformat(x['date']);close=aware(x['bar_close_at']);at=aware(x['assumed_available_at']);assert close.date()==d and close<at;days.append(d)
 if not days or days!=sorted(set(days))or days[0]!=start or days[-1]!=end or m['rows']!=len(days)*len(ids):raise ValueError('COMPLETE_CALENDAR_GRID_REQUIRED')
 for a,b in zip(m['calendar'],m['calendar'][1:]):
  if aware(a['assumed_available_at'])!=aware(b['bar_close_at']):raise ValueError('STRICT_NEXT_LOGICAL_SESSION_CLOCK')
 for s in schedules:
  x=next((x for x in m['calendar']if x['date']==s['observation_cutoff']),None)
  if x is None or aware(x['assumed_available_at'])>aware(s['signal_at']):raise ValueError('SIGNAL_BEFORE_ENDPOINT_READY')
 if set(execution)-{'artifact_root','resume','run_id','artificial_interrupt_after_commits'}:raise ValueError('EXECUTION_OPTIONS')
 out=Path(execution['artifact_root']).resolve()
 if not out.is_relative_to(H.resolve()):raise ValueError('OWN_OUTPUT_ROOT_ONLY')
 return routes,m,out

def calculate_scoped(calls,scope,input_manifest,execution,*,registry):
 start=time.monotonic();routes,m,out=validate_metadata(calls,scope,input_manifest,execution,registry)
 # Reuse actual Stage5 guard. No payload hash/stat/open has happened at this point.
 import worker
 entry=worker.RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py'
 __import__('sys').path.insert(0,str(entry.parent))
 rd=worker.module('_prepared_existing_stage5',entry).Stage5Reader();worker.GUARDS.clear()
 for r in routes:worker.guards(r,rd)
 events=[dict(phase='ALL_SCOPE_ROLE_VERSION_UNIT_CLOCK_GUARDS_PASSED',guards=list(worker.GUARDS))]
 kernels={}
 for r in routes:
  group=registry.data['groups'][r['group']];deps=json.loads(checked(group['input_manifest_binding']).read_text())['dependencies'];filename='stable_project.py'if r['_sid']=='TALIB::SMA'else'native.py';pin=next(p for p in deps if p['path']==str(Path(group['folder'])/filename));kernels[r['route_id']]=pin
  if r['_sid']=='TALIB::EMA':
   for dependency in deps:
    if dependency['path'].endswith(('source_reference.dylib','contract.json')):checked(dependency)
  checked(pin) # Public code, actual accepted dependency.
 code={str(H/n):sha(H/n)for n in ['api.py','worker.py','prepared_adapter.py']}
 graph=dict(component_bindings={r['route_id']:registry.data['groups'][r['group']]['input_manifest_binding']for r in routes},calls=calls,scope=scope,input_manifest=input_manifest,kernels=kernels,code=code,coverage=registry.data['coverage_pin'],stage5_identity=rd.guard_identity())
 run_id=hashlib.sha256(canonical(graph).encode()).hexdigest()
 if execution.get('run_id',run_id)!=run_id:raise ValueError('RESUME_BINDING_MISMATCH')
 if out.exists()and(out/'run.json').exists():
  prior=json.loads((out/'run.json').read_text())
  if prior['run_id']!=run_id:raise ValueError('RESUME_BINDING_MISMATCH')
  if not execution.get('resume'):raise ValueError('EXPLICIT_RESUME_REQUIRED')
 else:out.mkdir(parents=True,exist_ok=True);put_atomic(out/'run.json',dict(run_id=run_id,graph=graph,status='INCOMPLETE'))
 expected={s['period_id']:{(r['_sid'],r['route_id'],sid,s['period_id'],'outReal')for r in routes for sid in scope['security_ids']}for s in scope['signal_schedule']}
 key=lambda x:(x['source_id'],x['evidence_ref'].removeprefix('unified:'),x['security_id'],x['period_id'],x['component_id'])
 rows=None;byid=None;commits=[];allrows=[];data_reads=0;new_commits=0;recursive_cache={};kernel_calls=[]
 for s in scope['signal_schedule']:
  period=s['period_id'];part=out/('part_'+period+'.json');commit=out/('commit_'+period+'.json')
  if commit.exists():
   receipt=json.loads(commit.read_text());assert receipt['run_id']==run_id;got=json.loads(checked(receipt['part']).read_text());commits.append(dict(period=period,resumed=True,part=receipt['part']))
  else:
   if rows is None:
    events.append(dict(phase='PAYLOAD_HASH_AND_DECODE_START'));p=checked(m['payload']);rows=json.loads(p.read_text());data_reads+=1
    if not isinstance(rows,list)or len(rows)!=m['rows']:raise ValueError('PAYLOAD_ROW_COUNT')
    calendar={x['date']:x for x in m['calendar']};byid={sid:{}for sid in scope['security_ids']}
    for x in rows:
     if set(x)!=set(COLUMNS)or x['security_id']not in byid or x['date']not in calendar:raise ValueError('ROW_SCHEMA_ID_DATE')
     if x['date']in byid[x['security_id']]:raise ValueError('DUPLICATE_INPUT_KEY')
     if x['snapshot_id']!=m['snapshot_id']or x['actual_available_at']is not None or x['assumed_available_at']!=calendar[x['date']]['assumed_available_at']:raise ValueError('SNAPSHOT_OR_AVAILABILITY')
     if type(x['observed'])is not bool or x['quality']not in ['VALID','SOURCE_NULL','CACHE_GAP','REJECTED_QUALITY']:raise ValueError('QUALITY_STATE')
     if not x['observed']and(x['close']is not None or x['source_ordinal']is not None):raise ValueError('GAP_RAW_LOCATOR')
     if x['observed']and(type(x['source_ordinal'])is not int or x['source_ordinal']<0):raise ValueError('ARTIFICIAL_ORDINAL')
     byid[x['security_id']][x['date']]=x
    if any(set(v)!=set(calendar)for v in byid.values()):raise ValueError('COMPLETE_GRID_NO_COMPRESSION')
    events.append(dict(phase='PAYLOAD_VERIFIED_DECODED',rows=len(rows)))
   got=[]
   for r in routes:
    kernel=worker.module('_scoped_stable_'+r['route_id'][:12],kernels[r['route_id']]['path']);n=r['parameters']['optInTimePeriod']
    dates=[x['date']for x in m['calendar']if x['date']<=s['observation_cutoff']]
    if r['_sid']=='TALIB::SMA':dates=dates[-n:]
    for sid in scope['security_ids']:
     window=[byid[sid][d]for d in dates];at=max((x['assumed_available_at']for x in window),default=None);state='VALID';value=None
     if len(window)<n:state='INSUFFICIENT_HISTORY'
     elif any(not x['observed']for x in window):state='CACHE_GAP'
     elif any(x['quality']!='VALID'or x['close']is None for x in window):state=next((x['quality']for x in window if x['quality']!='VALID'),'SOURCE_NULL')
     elif any(not __import__('math').isfinite(x['close'])or x['close']<=0 for x in window):state='REJECTED_QUALITY'
     elif any(aware(x['assumed_available_at'])>aware(s['signal_at'])for x in window):state='NOT_YET_AVAILABLE'
     else:
      if r['_sid']=='TALIB::SMA':value=kernel.compute('sma',{'close':[x['close']for x in window]},r['parameters'])[0]
      else:
       cache_key=(r['route_id'],sid)
       if cache_key not in recursive_cache:
        last=max(x['observation_cutoff']for x in scope['signal_schedule']);prefix=[]
        for d in [x['date']for x in m['calendar']if x['date']<=last]:
         x=byid[sid][d]
         if not x['observed']or x['quality']!='VALID'or x['close']is None or not __import__('math').isfinite(x['close'])or x['close']<=0:break
         prefix.append(x)
        begin,values=kernel.call(r['_sid'],{'close':[x['close']for x in prefix]},r['parameters']);assert begin==n-1 and len(values['outReal'])==len(prefix)-begin
        recursive_cache[cache_key]={prefix[i]['date']:v for i,v in enumerate(values['outReal'],begin)};kernel_calls.append(dict(source_id=r['_sid'],security_id=sid,prefix_rows=len(prefix),calls=1,seed_start=scope['warmup']['seed_start']))
       value=recursive_cache[cache_key][s['observation_cutoff']]
     got.append(worker.row(r,dict(version='ARTIFICIAL_SCOPED_CONTEXT_V1',period=period,score_at=s['signal_at'],availability_basis=scope['clock_model_id'],availability_model_id=scope['clock_model_id']),sid,value,state,()if state=='VALID'else(state,),at,component='outReal',unit=scope['unit']))
   keys=[key(x)for x in got];assert len(keys)==len(set(keys))and set(keys)==expected[period],'COMPLETE_OUTPUT_KEYS'
   put_atomic(part,got);pin=dict(path=str(part),bytes=part.stat().st_size,sha256=sha(part));put_atomic(commit,dict(run_id=run_id,period=period,part=pin,keys=len(keys)));commits.append(dict(period=period,resumed=False,part=pin));new_commits+=1
   if execution.get('artificial_interrupt_after_commits')==new_commits:
    put_atomic(out/'interrupt.json',dict(origin='ARTIFICIAL',after_commits=new_commits,run_id=run_id,PID=os.getpid(),committed_periods=[x['period']for x in commits]));raise RuntimeError('ARTIFICIAL_INJECTED_INTERRUPT_AFTER_ATOMIC_COMMIT')
  keys=[key(x)for x in got];assert len(keys)==len(set(keys))and set(keys)==expected[period],'COMMIT_COMPLETE_KEYS';allrows.extend(got)
 assert len({key(x)for x in allrows})==len(allrows)
 receipt=dict(status='COMPLETE_ARTIFICIAL_SCOPED_SMA_OR_EMA',run_id=run_id,origin='ARTIFICIAL',source_ids=sorted({r['_sid']for r in routes}),rows=len(allrows),payload_decodes=data_reads,kernel_calls=kernel_calls,events=events,commits=commits,seconds=time.monotonic()-start,PID=os.getpid(),peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,new_real_body_reads=0,scope_family_support=['finite SMA','strict-prefix EMA full-prefix replay, no state reset'],other_families='SCOPED_ADAPTER_PENDING; fixed lane retained')
 put_atomic(out/'receipt.json',receipt);put_atomic(out/'run.json',dict(run_id=run_id,graph=graph,status='COMPLETE',rows=len(allrows)))
 output=[]
 for x in allrows:x['reason_codes']=tuple(x['reason_codes']);output.append(types().FeatureRow(**x))
 return output,[receipt]

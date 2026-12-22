"""Shared prepared OHLCV finite-window adapter, unchanged accepted numerical kernels."""
from pathlib import Path
from datetime import datetime,date
from dataclasses import asdict
from collections import defaultdict
import hashlib,importlib.util,json,os,resource,subprocess,sys,time
from api import H,PROJECT,Registry,checked,canonical,types
FIELDS=['open','high','low','close','volume']
COLS=['native_security_id','session_date',*FIELDS,'source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal','bar_close_at','origin','snapshot_id']
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put_atomic(p,x):
 p=Path(p);tmp=p.with_name(p.name+'.tmp');tmp.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n');os.replace(tmp,p)
def load_exact(name,path):
 p=Path(path).resolve();s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def preflight(calls,scope,binding,execution,registry):
 if scope.get('version')!='ARTIFICIAL_TECHNICAL_BARS_V2'or scope.get('origin')!='ARTIFICIAL':raise ValueError('ARTIFICIAL_TECHNICAL_CONTEXT_ONLY')
 expected_scope={'version','origin','security_ids','observation_start','observation_end','signal_schedule','input_frequency','score_frequency','price_basis','volume_basis','clock_model_id','seed_starts','gap_policy'}
 if set(scope)!=expected_scope:raise ValueError('EXACT_TECHNICAL_SCOPE_FIELDS')
 identity=json.loads((H/'registry_identity.json').read_text());checked(identity)
 if registry.data!=json.loads(Path(identity['path']).read_text()):raise ValueError('REGISTERED_ROUTE_SNAPSHOT_REQUIRED')
 ids=scope['security_ids']
 if not ids or len(ids)!=len(set(ids))or any(not isinstance(x,str)or not x.startswith('ARTIFICIAL:')for x in ids):raise ValueError('UNIQUE_ARTIFICIAL_SECURITY_KEYS')
 if scope['input_frequency']!='daily'or scope['score_frequency']!='monthly'or scope['price_basis']!='SNAPSHOT_SPLIT_ADJUSTED_OHLC_USD_PER_SHARE'or scope['volume_basis']!='SNAPSHOT_SPLIT_ADJUSTED_SHARE_QUANTITY'or scope['clock_model_id']!='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE':raise ValueError('FIELD_UNITS_FREQUENCY_CLOCK_PROFILE')
 if scope['gap_policy']!='REQUIRE_FULL_DECLARED_PREFIX_NO_RESET'or not isinstance(scope['seed_starts'],dict):raise ValueError('EXPLICIT_PREFIX_POLICY')
 if execution is None or set(execution)-{'artifact_root','resume','root_authorization','artificial_interrupt_after_commits'}:raise ValueError('TECHNICAL_EXECUTION_OPTIONS')
 if 'artificial_interrupt_after_commits'in execution and(type(execution['artificial_interrupt_after_commits'])is not int or execution['artificial_interrupt_after_commits']not in [1,2]):raise ValueError('BOUNDED_ARTIFICIAL_INTERRUPT_ONLY')
 # Reuse explicit approved ARTIFICIAL roots protocol from the accepted implementation.
 before=list(sys.path)
 try:
  root_module=load_exact('_technical_existing_root_protocol',H.parent/'B_阶段6统一调用_v7/approved_roots.py');roots=root_module.authorization(execution);root_module.require_path(binding['path'],roots,'input');out=root_module.require_path(execution['artifact_root'],roots,'output')
 finally:sys.path[:]=before
 if set(binding)!={'path','bytes','sha256'}or binding['bytes']>1048576:raise ValueError('TECHNICAL_METADATA_BUDGET')
 m=json.loads(checked(binding).read_text())
 if set(m)!={'schema','origin','scope','packet','rows','columns','calendar','snapshot_id','logical_fields'}or m['schema']!='ARTIFICIAL_TECHNICAL_BARS_INPUT_V1'or m['origin']!='ARTIFICIAL'or canonical(m['scope'])!=canonical(scope)or m['columns']!=COLS:raise ValueError('EXACT_PREPARED_TECHNICAL_MANIFEST')
 root_module.require_path(m['packet']['path'],roots,'input')
 if type(m['rows'])is not int or not 0<m['rows']<=4096 or not 0<m['packet']['bytes']<=1048576:raise ValueError('TECHNICAL_ARTIFICIAL_INPUT_LIMIT')
 routes=[];groups={};seen=set()
 for call in calls:
  if set(call)!={'source_id','source_version','route_id','project_version','input_basis','parameters','variant_key','purpose'}:raise ValueError('EXACT_CALL_FIELDS')
  clean=registry.call(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']})
  if clean!=call or call['route_id']in seen:raise ValueError('UNIQUE_EXACT_ROUTE_CALL')
  seen.add(call['route_id']);rt=registry.resolve(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']});g=registry.data['groups'][rt['group']];d=rt.get('source_entry')or{}
  if g['kind']not in ['technical17','technical_bulk']:raise NotImplementedError('OTHER_SOURCE_FAMILY_NOT_THIS_ADAPTER')
  if d.get('category',d.get('kind'))=='STRICT_PREFIX_STATE':
   seed=rt['registered_seed_start']
   if scope['seed_starts'].get(rt['route_id'])!=seed or scope['observation_start']!=seed:raise ValueError('REGISTERED_RECURSIVE_SEED_START_REQUIRED')
  if not set(d.get('fields',['close']))<=set(FIELDS):raise NotImplementedError('OTHER_INPUT_FIELD_FAMILY')
  routes.append(dict(rt,_sid=call['source_id'],_source_version=call['source_version'],_input_manifest_sha256=binding['sha256']));groups[g['group']]=g
 prefix_ids={rt['route_id']for rt in routes if rt['source_entry'].get('category',rt['source_entry'].get('kind'))=='STRICT_PREFIX_STATE'}
 if set(scope['seed_starts'])!=prefix_ids:raise ValueError('EXACT_RECURSIVE_ROUTE_SEED_KEYS')
 logical=sorted({f for r in routes for f in r['source_entry'].get('fields',['close'])})
 if m['logical_fields']!=logical:raise ValueError('EXACT_CONSUMED_ROLE_FIELD_UNION')
 calendar=m['calendar'];dates=[x['date']for x in calendar]
 if not dates or dates!=sorted(set(dates))or dates[0]!=scope['observation_start']or dates[-1]!=scope['observation_end']or m['rows']!=len(dates)*len(ids):raise ValueError('COMPLETE_DECLARED_CALENDAR')
 def aware(v):
  d=datetime.fromisoformat(v)
  if d.tzinfo is None or d.utcoffset()is None:raise ValueError('AWARE_CLOCK_REQUIRED')
  return d
 for i,x in enumerate(calendar):
  if set(x)!={'date','bar_close_at','assumed_available_at'}or aware(x['bar_close_at']).date()!=date.fromisoformat(x['date'])or not aware(x['bar_close_at'])<aware(x['assumed_available_at']):raise ValueError('CALENDAR_CLOCK')
  if i+1<len(calendar)and aware(x['assumed_available_at'])!=aware(calendar[i+1]['bar_close_at']):raise ValueError('NEXT_SESSION_CHAIN')
 periods=[];clocks=[]
 for s in scope['signal_schedule']:
  if set(s)!={'period_id','observation_cutoff','signal_at'}or s['observation_cutoff']not in dates or s['period_id']!=s['observation_cutoff'][:7].replace('-',''):raise ValueError('EXACT_SIGNAL_PERIOD')
  at=aware(s['signal_at']);cal=calendar[dates.index(s['observation_cutoff'])]
  if at<aware(cal['assumed_available_at']):raise ValueError('SIGNAL_BEFORE_READY')
  periods.append(s['period_id']);clocks.append(at)
 if not periods or len(periods)!=len(set(periods))or clocks!=sorted(set(clocks)):raise ValueError('UNIQUE_ORDERED_PERIODS')
 if m['rows']*len(groups)>4096 or m['packet']['bytes']*len(groups)>1048576:raise ValueError('AGGREGATE_GROUP_REPLAY_BUDGET')
 # Runtime source/binary/contract pins only: never historical expected answers or paid inputs.
 runtime=json.loads((H/'technical_runtime_pins.json').read_text())
 for group in groups:
  for pin in runtime['groups'][group]:checked(pin)
 # Every actual requested role passes before any group may read shared payload.
 worker=load_exact('_technical_active_meta_worker',H/'worker.py');entry=H.parent.parent/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';oldpath=list(sys.path)
 try:
  sys.path.insert(0,str(entry.parent));rd=worker.module('_technical_actual_Stage5_reader',entry).Stage5Reader();worker.GUARDS.clear()
  for rt in routes:worker.guards(rt,rd)
 finally:sys.path[:]=oldpath
 return routes,groups,m,out,dict(status='ALL_REQUESTED_SOURCE_ROLE_UNIT_CLOCK_GUARDS_PASSED',guards=list(worker.GUARDS),stage5_identity=rd.guard_identity(),active_worker_file=worker.__file__,packet_hash_or_decode=False,root_authorization=roots['binding'])

def identity_pin(path):
 p=Path(path).resolve();return dict(path=str(p),bytes=p.stat().st_size,sha256=sha(p))

def expected_schema():
 import pyarrow as pa
 return pa.schema([('native_security_id',pa.string()),('session_date',pa.date32()),*[(f,pa.float64())for f in FIELDS],('source_observation_present',pa.bool_()),('field_issue_mask',pa.uint32()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('published_at',pa.timestamp('ns',tz='UTC')),('available_at',pa.timestamp('ns',tz='UTC')),('parquet_physical_ordinal',pa.int64()),('bar_close_at',pa.timestamp('ns',tz='UTC')),('origin',pa.string()),('snapshot_id',pa.string())])

def calculate_technical_scope(calls,scope,input_manifest,execution,*,registry):
 start=time.monotonic();routes,groups,m,out,guard=preflight(calls,scope,input_manifest,execution,registry);out.mkdir(parents=True,exist_ok=True)
 put_atomic(out/'parent_preflight.json',guard);rows=[];receipts=[];expected=set()
 for name,g in groups.items():
  rr=[rt for rt in routes if rt['group']==name];cc=[c for c in calls if c['route_id']in{r['route_id']for r in rr}];sub=dict(execution,artifact_root=str(out/('group_'+hashlib.sha256(name.encode()).hexdigest()[:12])))
  request=dict(registry_identity=identity_pin(registry.path),calls=cc,all_calls=calls,scope=scope,input_manifest=input_manifest,execution=sub,registry=str(registry.path),group=name,parent_guard=guard)
  p=subprocess.run([str(PROJECT/'.venv-qlib/bin/python'),'-B',str(H/'technical_worker.py')],input=json.dumps(request),capture_output=True,text=True,cwd=PROJECT)
  if p.returncode:put_atomic(out/'failed_group.json',dict(group=name,exit=p.returncode,stderr=p.stderr));raise RuntimeError('TECHNICAL_GROUP_FAILED:'+name+':'+p.stderr[-3000:])
  result=json.loads(p.stdout);receipts.append(result['receipt'])
  for x in result['rows']:x['reason_codes']=tuple(x['reason_codes']);rows.append(types().FeatureRow(**x))
  for rt in rr:
   components=rt.get('outputs')or[rt['_sid']]
   if g['kind']=='technical17':components=[rt['_sid']]
   expected.update((rt['_sid'],rt['route_id'],sid,s['period_id'],component)for sid in scope['security_ids']for s in scope['signal_schedule']for component in components)
 actual=[(x.source_id,x.evidence_ref.removeprefix('unified:'),x.security_id,x.period_id,x.component_id)for x in rows]
 assert len(actual)==len(set(actual))and set(actual)==expected,'PARENT_COMPLETE_EXPECTED_KEYSET'
 put_atomic(out/'batch_receipt.json',dict(status='ARTIFICIAL_TECHNICAL_CALLABILITY_EXECUTED_NOT_ALL_NEW_NUMERIC_ORACLES',origin='ARTIFICIAL',source_ids=len({r['_sid']for r in routes}),route_calls=len(routes),output_rows=len(rows),groups=len(groups),group_receipts=receipts,parent_guard=guard,exact_expected_keys=True,seconds=time.monotonic()-start,source_original_reads=0,paid_payload_reads=0,new_source_definition_count=0))
 return rows,receipts

def calculate_group(q):
 import pyarrow as pa,pyarrow.parquet as pq
 pa.set_cpu_count(2);pa.set_io_thread_count(1)
 checked(q['registry_identity']);r=Registry(q['registry']);routes,groups,m,out,guard=preflight(q['all_calls'],q['scope'],q['input_manifest'],q['execution'],r);name=q['group'];g=groups[name];routes=[x for x in routes if x['group']==name];scope=q['scope'];start=time.monotonic()
 raw=Path(m['packet']['path']).read_bytes();assert len(raw)==m['packet']['bytes']and hashlib.sha256(raw).hexdigest()==m['packet']['sha256'];table=pq.read_table(pa.BufferReader(raw));assert table.schema.equals(expected_schema(),check_metadata=False)and table.num_rows==m['rows'],'EXACT_ARROW_PHYSICAL_TYPES';data=table.to_pylist();keys=[];calendar={x['date']:x for x in m['calendar']}
 for row in data:
  sid=row['native_security_id'];day=str(row['session_date']);assert row['origin']=='ARTIFICIAL'and row['snapshot_id']==m['snapshot_id']and sid in scope['security_ids']and day in calendar
  assert row['published_at']is None and row['available_at']is None and row['assumed_available_at']==datetime.fromisoformat(calendar[day]['assumed_available_at'])
  assert row['bar_close_at']==datetime.fromisoformat(calendar[day]['bar_close_at'])and type(row['source_observation_present'])is bool and type(row['field_issue_mask'])is int
  keys.append((sid,day))
 assert len(keys)==len(set(keys))and set(keys)=={(sid,d)for sid in scope['security_ids']for d in calendar},'NO_DROP_OR_COMPRESS_CALENDAR'
 worker=load_exact('_technical_active_compute_worker',H/'worker.py');adapter=load_exact('_technical_existing_rows_adapter',H/'technical_rows_adapter.py');original=json.loads(checked(g['contract']).read_text());audit=[]
 def evaluate(s):
  selected=[row for row in data if str(row['session_date'])<=s['observation_cutoff']];c=dict(original,version=scope['version'],fixed_IDs=scope['security_ids'],IDs=scope['security_ids'],score_at=s['signal_at'],endpoint=s['observation_cutoff'],period=s['period_id'],expected_sessions=sum(d<=s['observation_cutoff']for d in calendar),availability_basis=scope['clock_model_id'],availability_model_id=scope['clock_model_id'])
  if g['kind']=='technical_bulk':answer=adapter.calculate_prepared_rows(g,c,routes,selected,module=worker.module,row=worker.row,checked=checked,NUM=H.parent)
  else:
   # Existing default17 source loop, same quality/window functions and native call.
   folder=Path(g['folder']);native=worker.module('_shared_default17_native',checked(g['operator']));kernel=worker.module('_shared_default17_requirements',folder/'kernel.py');answer=[]
   for sid in scope['security_ids']:
    seq=sorted([x for x in selected if x['native_security_id']==sid],key=lambda x:x['session_date'])
    for rt in routes:
     d=rt['source_entry'];name=d['function'].upper();window=seq[-d['window_container_bars']:];state=kernel.usable_window(name,window,datetime.fromisoformat(c['score_at']))if len(window)>=d['window_container_bars']else'INSUFFICIENT_MINIMUM_HISTORY';deps=[window[i]for i in kernel.required_positions(name,len(window))]if len(window)>=d['window_container_bars']else window;value=None
     if state=='VALID':begin,values=native.call(name,[x['close']for x in window],rt['parameters']);assert begin==len(window)-1 and len(values)==1;value=values[0]
     available=max((x['assumed_available_at']for x in deps),default=None);answer.append(worker.row(rt,c,sid,value,state,()if state=='VALID'else(state,),available,unit=d['output_units']))
  audit.append(dict(period=s['period_id'],input_rows=len(selected),logical_sessions=c['expected_sessions'],active_worker_file=worker.__file__,source_adapter_file=adapter.__file__))
  return answer
 from scoped_parts import execute_parts
 components={rt['route_id']:([rt['_sid']]if g['kind']=='technical17'else rt['outputs'])for rt in routes};graph=dict(origin='ARTIFICIAL',calls=q['calls'],scope=scope,input_manifest=q['input_manifest'],component=g['contract'],code={str(H/p):sha(H/p)for p in ['api.py','worker.py','prepared_technical.py','technical_rows_adapter.py','scoped_parts.py']})
 from scoped_parts import binding_graph
 graph=binding_graph(graph,registry=r,routes=routes,group=g,guard=guard,H=H)
 output,receipt=execute_parts(graph,scope,out,q['execution'],evaluate,routes,components=components)
 receipt.update(group=q['group'],origin='ARTIFICIAL',PID=os.getpid(),packet_file_bytes=len(raw),packet_opens=1,decoded_rows=len(data),guard=guard,audit=audit,seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024),new_source_or_paid_reads=0)
 return output,receipt

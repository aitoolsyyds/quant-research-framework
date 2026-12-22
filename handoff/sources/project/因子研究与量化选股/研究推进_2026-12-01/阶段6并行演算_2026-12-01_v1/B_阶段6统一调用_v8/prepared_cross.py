"""Supplied artificial full historical pool, accepted Formulaic029 pure kernel."""
from pathlib import Path
from datetime import date
import json,math,time,os,resource
from api import H,Registry,checked,canonical
from prepared_adapter import SCOPE_KEYS,CALL_KEYS,COLUMNS,aware,put_atomic,sha
from approved_roots import authorization,require_path

def validate(calls,scope,binding,execution,registry):
 roots=authorization(execution);require_path(binding['path'],roots,'input')
 if set(scope)!=SCOPE_KEYS or scope['origin']!='ARTIFICIAL'or scope['version']!='ARTIFICIAL_SCOPED_CONTEXT_V1':raise ValueError('ARTIFICIAL_EXACT_CROSS_SCOPE')
 ids=scope['security_ids']
 if not ids or len(ids)!=len(set(ids))or any(not p.startswith('ARTIFICIAL:')for p in ids):raise ValueError('EXPLICIT_FULL_HISTORY_UNION')
 if scope['input_frequency']!='daily'or scope['score_frequency']!='monthly'or scope['price_basis']!='SNAPSHOT_SPLIT_ADJUSTED_CLOSE'or scope['unit']!='USD_PER_SNAPSHOT_SPLIT_SHARE'or scope['clock_model_id']!='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE':raise ValueError('CROSS_BASIS_UNIT_CLOCK')
 if scope['warmup']!={'mode':'FINITE_DYNAMIC_POOL','window_units':'input_bars','minimum_bars':12,'missing_policy':'COMPLETE_HISTORICAL_POOLS_NO_COMPRESSION'}:raise ValueError('CROSS_LITERAL_WINDOW_POLICY')
 pool_binding=scope['pool_binding']
 if set(pool_binding)!={'version','manifest'}or pool_binding['version']!='ARTIFICIAL_FULL_DYNAMIC_POOL_V1':raise ValueError('POOL_BINDING_VERSION')
 require_path(pool_binding['manifest']['path'],roots,'input');pool=json.loads(checked(pool_binding['manifest']).read_text())
 if set(pool)!={'origin','qualification_version','dates','members_by_date','expected_count_by_date','knowledge_at_by_date','endpoint_ids_by_period'}or pool['origin']!='ARTIFICIAL'or pool['qualification_version']!='ARTIFICIAL_DECLARED_DYNAMIC_HISTORY_V1':raise ValueError('POOL_MANIFEST_SCHEMA')
 routes=[];seen=set()
 for c in calls:
  if set(c)!=CALL_KEYS:raise ValueError('EXACT_CALL_FIELDS_REQUIRED')
  clean=registry.call(**{k:c[k]for k in CALL_KEYS-{'route_id'}})
  if clean!=c or c['route_id']in seen:raise ValueError('EXACT_UNIQUE_CALL')
  seen.add(c['route_id']);rt=registry.resolve(**{k:c[k]for k in CALL_KEYS-{'route_id','purpose'}})
  if c['source_id']!='FORMULAIC101:029'or rt['group']!='C_Formulaic历史价格变化率八项_v6':raise NotImplementedError('SCOPED_CS_OTHER_SOURCE_NOT_YET_ADAPTED')
  routes.append(dict(rt,_sid=c['source_id'],_source_version=c['source_version'],_input_manifest_sha256=binding['sha256']))
 if not routes:raise ValueError('CALLS_REQUIRED')
 if binding['bytes']>65536:raise ValueError('METADATA_BUDGET')
 m=json.loads(checked(binding).read_text())
 if set(m)!={'schema','origin','snapshot_id','scope','columns','rows','payload','calendar'}or m['schema']!='SUPPLIED_PREPARED_INPUT_V1'or m['origin']!='ARTIFICIAL'or m['scope']!=scope or m['columns']!=COLUMNS:raise ValueError('EXACT_CROSS_MANIFEST')
 if type(m['rows'])is not int or not 0<m['rows']<=4096 or not 0<m['payload']['bytes']<=1048576:raise ValueError('ARTIFICIAL_INPUT_BUDGET')
 require_path(m['payload']['path'],roots,'input');dates=[x['date']for x in m['calendar']]
 if dates!=sorted(set(dates))or not dates or dates[0]!=scope['observation_start']or dates[-1]!=scope['observation_end']or pool['dates']!=dates or m['rows']!=len(dates)*len(ids):raise ValueError('EXACT_CALENDAR_AND_UNION_GRID')
 for key in ['members_by_date','expected_count_by_date','knowledge_at_by_date']:
  if set(pool[key])!=set(dates):raise ValueError('ALL_INTERMEDIATE_DATE_POOLS_REQUIRED')
 union=set()
 for i,d in enumerate(dates):
  x=m['calendar'][i]
  if set(x)!={'date','bar_close_at','assumed_available_at'}or aware(x['bar_close_at']).date()!=date.fromisoformat(d)or not aware(x['bar_close_at'])<aware(x['assumed_available_at']):raise ValueError('CALENDAR_CLOCK_SCHEMA')
  if i+1<len(dates)and aware(x['assumed_available_at'])!=aware(m['calendar'][i+1]['bar_close_at']):raise ValueError('NEXT_LOGICAL_SESSION_CHAIN')
  members=pool['members_by_date'][d]
  if len(members)!=len(set(members))or len(members)!=pool['expected_count_by_date'][d]or not set(members)<=set(ids):raise ValueError('COMPLETE_POOL_COUNT_IDENTITY')
  if aware(pool['knowledge_at_by_date'][d])>aware(x['bar_close_at']):raise ValueError('POOL_KNOWLEDGE_AFTER_RANK_DATE')
  union.update(members)
 if union!=set(ids):raise ValueError('EXACT_ALL_HISTORY_POOL_UNION')
 periods=[];clocks=[]
 for s in scope['signal_schedule']:
  if set(s)!={'period_id','observation_cutoff','signal_at'}or s['observation_cutoff']not in dates:raise ValueError('EXACT_SCORE_SCHEDULE')
  clock=aware(s['signal_at']);i=dates.index(s['observation_cutoff'])
  if clock<aware(m['calendar'][i]['assumed_available_at']):raise ValueError('SIGNAL_BEFORE_ENDPOINT_READY')
  if pool['endpoint_ids_by_period'].get(s['period_id'])!=pool['members_by_date'][s['observation_cutoff']]:raise ValueError('OUTPUT_POOL_IS_EXACT_ENDPOINT_POOL')
  periods.append(s['period_id']);clocks.append(clock)
 if not periods or len(periods)!=len(set(periods))or clocks!=sorted(set(clocks))or set(pool['endpoint_ids_by_period'])!=set(periods):raise ValueError('UNIQUE_COMPLETE_SCORE_PERIODS')
 if set(execution)-{'artifact_root','resume','run_id','artificial_interrupt_after_commits','root_authorization'}:raise ValueError('EXECUTION_OPTIONS')
 out=require_path(execution['artifact_root'],roots,'output');return routes,m,pool,out

def calculate_cross_scope(calls,scope,binding,execution,*,registry):
 start=time.monotonic();routes,m,pool,out=validate(calls,scope,binding,execution,registry)
 import worker,numpy as np
 entry=worker.RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';__import__('sys').path.insert(0,str(entry.parent));rd=worker.module('_scoped_CS_stage5',entry).Stage5Reader();worker.GUARDS.clear()
 for rt in routes:worker.guards(rt,rd)
 events=[dict(phase='ALL_SCOPE_ROLE_VERSION_UNIT_CLOCK_POOL_GUARDS_PASSED',guards=list(worker.GUARDS))]
 g=registry.data['groups'][routes[0]['group']];deps=json.loads(checked(g['input_manifest_binding']).read_text())['dependencies']
 for pin in deps:
  if Path(pin['path']).suffix in ['.py','.dylib','.so']:checked(pin)
 op=worker.module('_scoped_existing_formulaic029',checked(g['operator']))
 graph=dict(root_authorization=authorization(execution)['binding'],calls=calls,scope=scope,input_manifest=binding,component_binding=g['input_manifest_binding'],coverage=registry.data['coverage_pin'],stage5_identity=rd.guard_identity(),code={str(H/n):sha(H/n)for n in ['api.py','worker.py','prepared_adapter.py','prepared_cross.py','scoped_parts.py','approved_roots.py']})
 payload=None;prod=None;proofs=[];dates=[x['date']for x in m['calendar']];ids=scope['security_ids'];pools=[pool['members_by_date'][d]for d in dates]
 def evaluate(s):
  nonlocal payload,prod
  if payload is None:
   if Path(m['payload']['path']).stat().st_size>1048576:raise ValueError('ACTUAL_PAYLOAD_BUDGET')
   events.append(dict(phase='PAYLOAD_HASH_AND_DECODE_START'));payload=json.loads(checked(m['payload']).read_text());assert len(payload)==m['rows']
   matrices={f:np.full((len(ids),len(dates)),np.nan)for f in ['open','high','low','close','volume']};seen=set();source_ordinals=[];cal={x['date']:x for x in m['calendar']}
   for row in payload:
    if set(row)!=set(COLUMNS)or row['security_id']not in ids or row['date']not in cal:raise ValueError('STRICT_FIELD_ID_DATE_SCHEMA')
    key=(row['security_id'],row['date'])
    if key in seen:raise ValueError('DUPLICATE_BAR')
    seen.add(key)
    if row['snapshot_id']!=m['snapshot_id']or row['actual_available_at']is not None or row['assumed_available_at']!=cal[row['date']]['assumed_available_at']:raise ValueError('SNAPSHOT_OR_AVAILABLE_CLOCK')
    if type(row['observed'])is not bool or row['quality']not in ['VALID','SOURCE_NULL','CACHE_GAP','REJECTED_QUALITY','UNRESOLVED_UNIT']:raise ValueError('EXPLICIT_QUALITY_STATE')
    if not row['observed']and(row['close']is not None or row['source_ordinal']is not None):raise ValueError('ABSENT_SOURCE_LOCATOR')
    if row['observed']:
     if type(row['source_ordinal'])is not int or row['source_ordinal']<0:raise ValueError('ARTIFICIAL_ORDINAL')
     source_ordinals.append(row['source_ordinal'])
    if row['observed']and row['quality']=='VALID'and row['close']is not None and math.isfinite(row['close'])and row['close']>0:matrices['close'][ids.index(row['security_id']),dates.index(row['date'])]=row['close']
   if seen!={(p,d)for p in ids for d in dates}or len(source_ordinals)!=len(set(source_ordinals)):raise ValueError('COMPLETE_CALENDAR_UNION_AND_UNIQUE_ORDINALS')
   prod=op.Production(matrices,ids,pools);events.append(dict(phase='PAYLOAD_VERIFIED_DECODED',rows=len(payload)))
  t=dates.index(s['observation_cutoff']);outrows=[];before=len(prod.node_stats)
  for rt in routes:
   for identity in pool['endpoint_ids_by_period'][s['period_id']]:
    value=prod.value('029',identity,t)if t>=11 else None;state='VALID'if value is not None else'INSUFFICIENT_HISTORY'if t<11 else'BOUND_DEPENDENCY_OR_SOURCE_DOMAIN_INVALID'
    outrows.append(worker.row(rt,dict(version='ARTIFICIAL_SCOPED_CONTEXT_V1',period=s['period_id'],score_at=s['signal_at'],availability_basis=scope['clock_model_id'],availability_model_id=scope['clock_model_id']),identity,value,state,()if state=='VALID'else(state,),m['calendar'][t]['assumed_available_at'],component=rt['_sid'],unit='dimensionless cross-sectional rank plus time rank'))
  nodes=[dict(x,date=dates[x['date_index']])for x in prod.node_stats[before:]]
  for node in nodes:assert node['full_denominator']==pool['expected_count_by_date'][node['date']]
  proofs.append(dict(period=s['period_id'],endpoint=s['observation_cutoff'],endpoint_ids=pool['endpoint_ids_by_period'][s['period_id']],intermediate_nodes=nodes,pool_manifest=scope['pool_binding']['manifest'],dependency_logical_dates=dates[max(0,t-11):t+1],raw_source_ordinals='exact ordinal per artificial grid in immutable payload'))
  return outrows
 from scoped_parts import execute_parts
 rows,receipt=execute_parts(graph,scope,out,execution,evaluate,routes,components={rt['route_id']:[rt['_sid']]for rt in routes},output_ids_by_period=pool['endpoint_ids_by_period'],evidence=lambda period:[p for p in proofs if p['period']==period])
 receipt.update(events=events,payload_decodes=int(payload is not None),pool_proofs=[p for c in receipt['commits']for p in c['evidence']],seconds=time.monotonic()-start,PID=os.getpid(),peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,new_real_body_reads=0,scope_family_support='Formulaic029 artificial complete historical pools only')
 put_atomic(out/'receipt.json',receipt);return rows,[receipt]

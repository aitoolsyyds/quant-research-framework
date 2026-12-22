"""Original prepare, REAL origin, capturing fake engine only. No formula execution."""
from pathlib import Path
from datetime import date,datetime
from types import SimpleNamespace,MethodType
from copy import deepcopy
import sys,json,re,math,os
import production as p
def deny(event,args):
 if event=='open'and isinstance(args[0],(str,bytes,os.PathLike))and Path(os.fsdecode(args[0])).suffix in['.parquet','.npy','.npz']:raise PermissionError('PROVENANCE_TEST_NO_QUOTE_ARRAY_PAYLOAD')
sys.addaudithook(deny)
sys.path.insert(0,str(p.CANDIDATE));import context as c
private=p.load(p.CANDIDATE/'private.py','_real_provenance_private')
ctx=c.Context.real();ctx.adopt(c.pin(p.CANDIDATE/'ROOT_PROFILE_ADOPTION.json'))
code,path=private.text_function('native_api','prepare','NativeAPI');g=dict(check=c.need,date=date,re=re,math=math,REAL='REAL',MAX_DAYS=7400);exec(compile(code,path+':capturing_fakeengine','exec'),g)
checks=[];captured=[]
engine=SimpleNamespace(finite=SimpleNamespace(CLOCK=datetime.fromisoformat),prepare=lambda packet:captured.append(packet)or packet)
base=SimpleNamespace(origin='REAL',origin_prefix='B54_REAL_',locator_prefix='B54_REAL:',units={f:'ARTIFICIAL_TEST_UNIT'for f in c.FIELDS},mod=SimpleNamespace(digest=c.digest),engine=engine);base.prepare=MethodType(g['prepare'],base)
native=641563;day=date(2024,5,13);fact=ctx.rows[native,day.isoformat()];axes=c.audited_axes(fact)
locator='A61_REAL:NS2:P:'+':'.join(str(axes[k])for k in c.AXES)
clock='2024-05-14T20:00:00+00:00';calendar=[dict(date=day.isoformat(),close_at='2024-05-13T20:00:00+00:00',ready_at=clock)]
row=dict(security_id=f'SHARADAR:{native}',date=day.isoformat(),origin='REAL',present=True,actual_published_at=None,actual_available_at=None,locator=locator,assumed_available_at=clock,field_issue_mask=0,values={f:10.0 for f in c.FIELDS},quality={f:True for f in c.FIELDS},observed_null=[],ns2_role_audit_sha256=ctx.source_role_sha,ordinary_evidence_uris=fact['ordinary_evidence_uris'])
observed={day:row};opens={(native,day,axes['source_row_id']):10.0};proxy=private.ScopedAPI(base,ctx,native)
# Apply the ORIGINAL NativeAPI native-context adapter to a metadata-only fake finite module.
module=private.load_source('native_api');finite_path=module.N/'C_有限窗口135共享上下文_v39/component.py'
base.engine.finite.__dict__.update(__file__=str(finite_path),date=date,re=re,math=math,UNITS=base.units)
base.engine.public=SimpleNamespace(read=lambda path:Path(path).read_bytes())
module.NativeAPI._native_context(base)
def capture(packet):
 base.engine.finite.Context(packet)
 captured.append(packet);return packet
base.engine.prepare=capture
req=p.doc(p.scope_path(27,'2024','ns2')/'requests/641563.json')
provenance=dict(origin='REAL',snapshot=req['snapshot'],calendar_id=base.origin_prefix+'CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
packet=proxy.prepare(native,calendar,observed,opens,provenance=provenance)
assert packet['origin']=='REAL'and packet['snapshot']==provenance['snapshot']+'_'+c.digest(provenance)and packet['calendar_id']==provenance['calendar_id'];checks.append('complete_real_provenance_captured')
assert all(x['locator'].startswith('B54_REAL:NS2:P:2:641563:')for x in packet['rows'][0]['fields'].values());checks.append('eight_axis_real_field_locators')
def reject(label,fn,reason):
 before=len(captured)
 try:fn()
 except(ValueError,AssertionError)as e:assert reason in str(e),(label,str(e))
 else:raise AssertionError(label)
 assert len(captured)==before;checks.append(label)
def call(prov=provenance,obs=observed,op=opens,cal=calendar,pid=native):return proxy.prepare(pid,cal,obs,op,provenance=prov)
reject('empty_calendar_rejected',lambda:call(cal=[]),'PRICE_NATIVE_OR_SESSION_BOUND')
reject('nonpositive_native_rejected',lambda:proxy._prepare(proxy,0,calendar,observed,opens,provenance=provenance),'PRICE_NATIVE_OR_SESSION_BOUND')
reject('old_v1_snapshot_rejected',lambda:call(prov=dict(provenance,snapshot='NS2_ADOPTED_27_2024')),'EXPLICIT_NATIVE_SCOPE_SNAPSHOT')
reject('calendar_id_real_prefix_required',lambda:call(prov=dict(provenance,calendar_id='CAL_'+req['calendar']['sha256'])),'EXPLICIT_NATIVE_SCOPE_SNAPSHOT')
reject('synthetic_snapshot_rejected',lambda:call(prov=dict(provenance,snapshot='B54_FIXTURE_NS2')),'EXPLICIT_NATIVE_SCOPE_SNAPSHOT')
reject('provenance_origin_exact',lambda:call(prov=dict(provenance,origin='ARTIFICIAL_NATIVE_SHAPE')),'EXACT_NATIVE_SUPPLY_PROVENANCE')
reject('provenance_extra_key_rejected',lambda:call(prov=dict(provenance,extra=True)),'EXACT_NATIVE_SUPPLY_PROVENANCE')
for key in['open_projection_sha','base_supply_sha']:reject(key+'_malformed',lambda key=key:call(prov=dict(provenance,**{key:'A'*64})),'EXACT_NATIVE_INPUT_SHA_TYPES')
reject('observation_outside_calendar',lambda:call(cal=[dict(date='2024-05-14',ready_at=clock)]),'NATIVE_OBSERVATION_NOT_IN_CALENDAR')
for key,value in[('security_id','SHARADAR:1'),('actual_available_at',clock),('actual_published_at',clock),('present',False),('origin','ARTIFICIAL_NATIVE_SHAPE')]:
 bad={day:dict(row,**{key:value})};reject('row_'+key,lambda bad=bad:call(obs=bad),'EXACT_NATIVE_ROW_AND_ACTUAL_NULL')
bad={day:dict(row,assumed_available_at='2024-05-13T20:00:00+00:00')};reject('early_clock_rejected',lambda:call(obs=bad),'NATIVE_ASSUMED_CLOCK_PRECEDES_SESSION_MODEL')
bad={day:dict(row,field_issue_mask=-1)};reject('mask_domain',lambda:call(obs=bad),'EXACT_SOURCE_FIELD_QUALITY_MASK')
bad={day:dict(row,quality=dict(row['quality'],close=1))};reject('bool_quality_required',lambda:call(obs=bad),'EXACT_B51_ROLE_QUALITY')
reject('open_other_ordinal',lambda:call(op=opens|{(native,day,999999999):10.0}),'OPEN_FROM_DIFFERENT_NATIVE_DATE_OR_ORDINAL')
bad={day:dict(row,observed_null=['close'],values=dict(row['values'],close=None))};packet=call(obs=bad);assert packet['rows'][0]['fields']['close']['state']=='SOURCE_NULL';checks.append('null_not_zero')
packet=call(op={});assert packet['rows'][0]['fields']['open']['state']=='UNKNOWN'and ':NS2:OPEN_CACHE_GAP:2:'in packet['rows'][0]['fields']['open']['locator'];checks.append('open_cache_gap_not_null')
bad={day:dict(row,quality=dict(row['quality'],close=False))};packet=call(obs=bad);assert packet['rows'][0]['fields']['close']['state']=='KNOWN_INVALID';checks.append('quality_preserved')
# Downstream original REAL Context packet metadata gates; no get/calculate call.
valid_packet=deepcopy(packet)
def reject_packet(label,mutator,reason):
 bad=deepcopy(valid_packet);mutator(bad);reject(label,lambda:base.engine.finite.Context(bad),reason)
reject_packet('packet_extra_key',lambda x:x.update(extra=True),'ARTIFICIAL_ONLY_EXACT_SCHEMA_NO_LABELS')
reject_packet('packet_snapshot_real',lambda x:x.update(snapshot='NS2_ADOPTED'),'ARTIFICIAL_SNAPSHOT_CALENDAR')
reject_packet('packet_calendarid_real',lambda x:x.update(calendar_id='CAL_X'),'ARTIFICIAL_SNAPSHOT_CALENDAR')
reject_packet('packet_native_id',lambda x:x.update(ids=['ARTIFICIAL:1']),'ASCII_IDS_GRID_CAP4096')
reject_packet('packet_calendar_schema',lambda x:x['calendar'][0].update(extra=True),'CALENDAR_SCHEMA_DATE')
reject_packet('packet_strict_clock',lambda x:x['calendar'][0].update(ready_at=x['calendar'][0]['close_at']),'STRICT_READY_CLOCK')
reject_packet('packet_duplicate_row',lambda x:x['rows'].append(deepcopy(x['rows'][0])),'DUPLICATE_GRID_KEY')
reject_packet('packet_cell_schema',lambda x:x['rows'][0]['fields']['close'].update(extra=True),'EXACT_TYPED_CELL')
reject_packet('packet_locator_namespace',lambda x:x['rows'][0]['fields']['close'].update(locator='SYNTHETIC_A61:P:1'),'ARTIFICIAL_LOCATOR')
reject_packet('packet_null_zero_rejected',lambda x:x['rows'][0]['fields']['close'].update(state='SOURCE_NULL',value=0.0),'EXPLICIT_NULL_NOT_DEFAULT_ZERO')
# Every actual v2 ns2 request supplies REAL snapshot/calendar provenance to this exact prepare.
for b in[27,30]:
 for y in['2024','2025']:
  own=p.scope_path(b,y,'ns2');job,=p.doc(own/'QUEUE.json')['jobs'];request=p.doc(p.checked(job['request']));assert request['snapshot']==f'B54_REAL_NS2_ADOPTED_{b}_{y}'
  # Artificial values with this request's exact native identity/first physical axes.
  actual_native=job['native'];actual_day=date.fromisoformat(c.ALLOWED[actual_native]);actual_fact=ctx.rows[actual_native,actual_day.isoformat()];actual_axes=c.audited_axes(actual_fact)
  actual_clock=ctx.model_clocks[actual_day].isoformat();actual_cal=[dict(date=actual_day.isoformat(),close_at=actual_day.isoformat()+'T20:00:00+00:00',ready_at=actual_clock)]
  actual_row=dict(row,security_id=f'SHARADAR:{actual_native}',date=actual_day.isoformat(),locator='A61_REAL:NS2:P:'+':'.join(str(actual_axes[k])for k in c.AXES),assumed_available_at=actual_clock,ordinary_evidence_uris=actual_fact['ordinary_evidence_uris'])
  actual_proxy=private.ScopedAPI(base,ctx,actual_native)
  prov=dict(origin='REAL',snapshot=request['snapshot'],calendar_id='B54_REAL_CAL_'+request['calendar']['sha256'],open_projection_sha=request['native_index']['sha256'],base_supply_sha=request['input_manifest_sha256'])
  actual_proxy.prepare(actual_native,actual_cal,{actual_day:actual_row},{(actual_native,actual_day,actual_axes['source_row_id']):10.0},provenance=prov);checks.append(f'actual_request_real_frontdoor:{b}/{y}')
print(json.dumps(dict(status='ORIGINAL_REAL_PREPARE_CAPTURING_FAKEENGINE_PASSED',checks=checks,count=len(checks),captured_packets=len(captured),factor_engine_instances=0,actual_factor_calls=0,quote_payload_reads=0,formal_credit=0)))

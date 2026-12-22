"""Unified80 addition; delegates existing447, keeping explicit DTO lanes and source math."""
from pathlib import Path
from contextlib import contextmanager
from dataclasses import replace
from copy import deepcopy
import threading,json,hashlib,importlib.util,sys
H=Path(__file__).resolve().parent;LOCK=threading.RLock();VERSION='B30_RECURSIVE77_NATIVE3_UNIFIED_SUPPLIED_V1';ALIASES=('context','component','api','artificial_fixtures','fixtures','native','stable_project','stable_fosc','dependencies','consumer','input_checks','rickshaw_project','operators','flow_context','frozen_dependencies','phase_domain_v19','interval_export')
def data():return json.loads((H/'bindings.json').read_text())
def canon(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def checked(r):
 p=Path(r['path']).resolve()
 if p.name=='dependency_windows.json'or p.name in['incident_command_excerpt.txt','read_scope_incident.json']:raise ValueError('FORBIDDEN_OLD_BODY_SCOPE')
 b=data();allowed={str(Path(x['path']).resolve()):x for x in b['public_component_pins']+b['base_pins']+b['adoptions']+list(b['entries'].values())+[b['base_api']]};known=allowed.get(str(p))
 if known is None:raise ValueError('NOT_DECLARED_PUBLIC_DEPENDENCY')
 if (r['bytes'],r['sha256'])!=(known['bytes'],known['sha256']):raise ValueError('PIN_REFERENCE_DRIFT')
 raw=p.read_bytes()
 if len(raw)!=known['bytes']or hashlib.sha256(raw).hexdigest()!=known['sha256']:raise ValueError('PINNED_PUBLIC_CODE_DRIFT')
 return p
@contextmanager
def isolated():
 paths=sys.path[:];bytecode=sys.dont_write_bytecode;old={k:sys.modules.pop(k,None)for k in ALIASES};sys.dont_write_bytecode=True
 try:yield
 finally:
  sys.path[:]=paths;sys.dont_write_bytecode=bytecode
  for k,v in old.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v

def module(name,r):
 p=checked(r);s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m)
 if Path(m.__file__).resolve()!=p.resolve():raise ValueError('EXACT_MODULE_FILE')
 return m
class Registry:
 def __init__(self):self.data=data()
 def request(self,sid):
  if sid not in self.data['records']:raise ValueError('NOT_NEW80_USE_EXPLICIT_EXISTING_LANE')
  return deepcopy(dict(self.data['records'][sid],execution_version=VERSION,purpose='stage6_artificial_numeric_validation'))
def base():
 b=data()
 for ref in b['base_pins']:checked(ref)
 return module('_B30_FROZEN_B29',b['base_api'])
def Registry135():
 with LOCK,isolated():return base().Registry135()
def Registry210():
 with LOCK,isolated():return base().Registry210()
def Registry39():
 with LOCK,isolated():return base().Registry39()
def Registry63():
 with LOCK,isolated():return base().Registry()

def calculate_80_supplied(calls,*,context_headers,load_payload):
 R=Registry()
 if type(calls)is not list or not calls or len(calls)>80:raise ValueError('SELECTED80_CALL_COUNT')
 ids=[q.get('component_request',{}).get('source_id')for q in calls]
 if len(ids)!=len(set(ids)):raise ValueError('UNIQUE_SOURCES')
 for sid,q in zip(ids,calls):
  if canon(q)!=canon(R.request(sid)):raise ValueError('EXACT_SOURCE_PROFILE_PARAMETERS_ROLES_SEED')
 lanes={q['lane']for q in calls};expected={k:dict(origin='ARTIFICIAL',dto='B28_DECLARED_PREFIX_RECURSIVE'if k=='RECURSIVE77'else'D39_NATIVE_MONTHLY_FULL_REFERENCE')for k in lanes}
 if canon(context_headers)!=canon(expected):raise ValueError('EXACT_DISTINCT_ARTIFICIAL_HEADERS')
 with LOCK,isolated():
  b=R.data
  for ref in b['public_component_pins']+b['adoptions']:checked(ref)
  modules={k:module('_B30_'+k,b['entries'][k])for k in lanes};old=base();provider=old.base().base().base().patched21()
  packet=load_payload()
  if type(packet)is not dict or set(packet)!=lanes or any(type(p)is not dict or p.get('origin')!='ARTIFICIAL'for p in packet.values()):raise ValueError('EXACT_ARTIFICIAL80_PACKET')
  wire=canon(packet).encode();input_rows=sum(len(p.get('context',{}).get('rows',[]))+len(p.get('monthly',[]))+len(p.get('daily',[]))for p in packet.values())
  if len(wire)>8*1024*1024 or input_rows>4096:raise ValueError('ARTIFICIAL_4096FACTROWS_8MIB')
  fingerprint=hashlib.sha256(wire).hexdigest();outcomes={};prepared_hashes={};native=None
  if 'RECURSIVE77'in lanes:
   rec=modules['RECURSIVE77'].calculate_batch([q['component_request']for q in calls if q['lane']=='RECURSIVE77'],packet['RECURSIVE77']);outcomes['RECURSIVE77']=rec;prepared_hashes['RECURSIVE77']=rec['input_logical_sha256']
  if 'NATIVE3'in lanes:native=modules['NATIVE3'].Context(packet['NATIVE3']);prepared_hashes['NATIVE3']=hashlib.sha256(canon(native.dto).encode()).hexdigest()
  rows=[];diagnostics={};expected_keys=set();keys=set()
  for sid,q in zip(ids,calls):
   lane=q['lane'];req=q['component_request'];record=R.data['records'][sid]
   if lane=='RECURSIVE77':
    output=[r for r in outcomes[lane]['rows']if r['source_id']==sid];diagnostics[sid]=dict(rows=output,scope=outcomes[lane]['scope'],component_input_sha256=outcomes[lane]['input_logical_sha256']);schedules=packet[lane]['context']['schedules']
    for schedule in schedules:
     for security in schedule['output_ids']:
      for name in record['components']:expected_keys.add((sid,security,schedule['period_id'],name))
   else:
    result=modules[lane].calculate(req,native);output=result['rows'];diagnostics[sid]=result;schedules=packet[lane]['schedules']
    for schedule in schedules:
     for security in schedule['output_members']:
      for name in record['components']:expected_keys.add((sid,security,schedule['month'].replace('-',''),name))
   for r in output:
    name=r['component_id']if lane=='RECURSIVE77'else record['components'][0];key=(sid,r['security_id'],r['period_id'],name)
    if key in keys:raise ValueError('DUPLICATE_OUTPUT_COMPONENT')
    keys.add(key);kind=record['kinds'][name];raw=r['raw']if lane=='RECURSIVE77'else r['raw_value'];state={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[r['status']]if lane=='RECURSIVE77'else r['value_status'];unit=r['unit']if lane=='RECURSIVE77'else r['unit_basis']
    declared={'float64':'float','integer':'integer'}[r['scalar_kind']]if lane=='RECURSIVE77'else r['value_kind']
    if kind!=declared or raw is not None and(type(raw)is not int if kind=='integer'else type(raw)is not float):raise ValueError('DECLARED_RAW_KIND_NO_COERCION')
    actual_project=r['project_version']if lane=='RECURSIVE77'else r['project_definition_version']
    if actual_project!=req['project_version']:raise ValueError('OUTPUT_PROJECT_BINDING')
    if lane=='RECURSIVE77'and r['parameters']!=req['parameters']:raise ValueError('OUTPUT_PARAMETER_BINDING')
    signal=r['signal_available_at'];wanted=next(s['signal_at']for s in schedules if s['period_id']==r['period_id'])if lane=='RECURSIVE77'else next(s['signal_available_at']for s in schedules if s['month'].replace('-','')==r['period_id'])
    if provider.aware(signal)!=provider.aware(wanted):raise ValueError('OUTPUT_SIGNAL_BINDING')
    call=dict(source_id=sid,security_id=r['security_id'],period_id=r['period_id'],signal_at=signal,request_id=':'.join(key));meta=dict(source_version=req['source_version'],project_version=req['project_version'],parameters=req.get('parameters',{}),context_version=req.get('execution_version',req.get('context_version')),route_id=req.get('source_route_id',hashlib.sha256(canon(req).encode()).hexdigest()),value_kind=kind,unit=unit)
    result=dict(source_id=sid,source_version=r.get('source_version',r.get('original_definition_version')),security_id=r['security_id'],period_id=r['period_id'],state=state,raw_value=raw,latest_input_available_at=r['latest_input_available_at'],reason=';'.join(r['reason_codes'])if lane=='RECURSIVE77'else r['reason']);feature=provider.make_feature(call,meta,result,fingerprint);rows.append(replace(feature,component_id=name))
  if keys!=expected_keys:raise ValueError('EXACT_COMPLETE80_KEYSET')
  if native is not None and prepared_hashes['NATIVE3']!=hashlib.sha256(canon(native.dto).encode()).hexdigest():raise ValueError('UNEXPECTED_NATIVE_PREPARED_MUTATION')
  return rows,dict(version=VERSION,loader_calls=1,input_rows=input_rows,input_bytes=len(wire),original_input_logical_sha256=fingerprint,prepared_lane_sha256=prepared_hashes,hash_relation='Original whole supplied packet retained; each existing component/prepared deepcopy has explicit lane hash; no original payload mutation',expected_keys=len(expected_keys),actual_keys=len(keys),component_diagnostics=diagnostics,recursive_numeric_cache_entries=outcomes.get('RECURSIVE77',{}).get('numeric_cache_entries'),native_shared_context=native is not None,native_tail_cache_months=0 if native is None else len(native.tail_cache),REAL_body_reads=0,new_math_count=0,effects=0)

def calculate_supplied(calls,*,lane,load_payload,context_headers=None,context_meta=None):
 if lane=='NEW80':return calculate_80_supplied(calls,context_headers=context_headers,load_payload=load_payload)
 with LOCK,isolated():return base().calculate_supplied(calls,lane=lane,load_payload=load_payload,context_headers=context_headers,context_meta=context_meta)

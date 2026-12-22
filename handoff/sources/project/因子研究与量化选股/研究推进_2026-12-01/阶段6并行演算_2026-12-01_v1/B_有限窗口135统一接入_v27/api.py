"""Add selected finite135 to accepted249 supplied lanes by reference, no copied math."""
from pathlib import Path
from contextlib import contextmanager
from dataclasses import replace
import threading,json,hashlib,importlib.util,sys,math
H=Path(__file__).resolve().parent;LOCK=threading.RLock();VERSION='B27_ARTIFICIAL_SELECTED135_UNIFIED_SUPPLIED'
# Explicit generic aliases used by the frozen technical_rows adapter, plus accepted249 aliases.
ALIASES=('context','component','api','artificial_fixtures','fixtures','native','stable_project','stable_fosc','dependencies','consumer','input_checks','rickshaw_project')
def canon(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def checked(r):
 p=Path(r['path']);b=p.read_bytes()
 if len(b)!=r['bytes']or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('FROZEN_PUBLIC_DEPENDENCY_DRIFT')
 return p
@contextmanager
def isolated():
 paths=sys.path[:];old={k:sys.modules.pop(k,None)for k in ALIASES}
 try:yield
 finally:
  sys.path[:]=paths
  for k,v in old.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v

def module(name,r):
 p=checked(r);s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m)
 if Path(m.__file__).resolve()!=p.resolve():raise ValueError('EXACT_MODULE_PATH')
 return m
class Registry:
 def __init__(self):self.data=json.loads((H/'bindings.json').read_text())
 def request(self,sid):
  if sid not in self.data['records']:raise ValueError('NOT_SELECTED135_USE_EXISTING_EXPLICIT_LANE')
  r=self.data['records'][sid];return dict(r,execution_version=VERSION,origin='ARTIFICIAL',purpose='stage6_artificial_numeric_validation')

def base():
 b=Registry().data
 for ref in b['base_runtime_pins']:checked(ref)
 return module('_B27_FROZEN_B26',b['base_api'])
def Registry210():
 with LOCK,isolated():return base().Registry210()
def Registry39():
 with LOCK,isolated():return base().Registry39()

def calculate_135_supplied(calls,*,context_headers,load_payload):
 R=Registry()
 if type(calls)is not list or not calls or len(calls)>135:raise ValueError('SELECTED135_CALL_COUNT')
 ids=[q.get('component_request',{}).get('source_id')for q in calls]
 if len(ids)!=len(set(ids)):raise ValueError('UNIQUE_SOURCE_CALLS')
 for q,sid in zip(calls,ids):
  if canon(q)!=canon(R.request(sid)):raise ValueError('EXACT_SOURCE_VERSION_ROUTE_COMPONENT_ROLE_AND_PARAMETERS')
 expected=dict(origin='ARTIFICIAL',input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute')
 if canon(context_headers)!=canon(expected):raise ValueError('EXACT_ARTIFICIAL_FINITE_DTO_HEADER')
 with LOCK,isolated():
  b=R.data
  for ref in [b['type_contract'],b['source_routes'],b['runtime_bindings'],b['controller_acceptance']]:checked(ref)
  c=module('_B27_C40_ACTIVE',b['entry']);provider=base().base().patched21()
  dto=load_payload()
  if type(dto)is not dict or dto.get('origin')!='ARTIFICIAL':raise ValueError('ARTIFICIAL_BODY_ONLY')
  wire=canon(dto).encode()
  if len(dto.get('rows',[]))>4096 or len(wire)>8*1024*1024:raise ValueError('FINITE_PACKET_4096ROWS_8MIB')
  # Original Context validates complete grid, schedules, native roles, quality and clocks.
  fingerprint=hashlib.sha256(wire).hexdigest();features=[];diagnostics={};keys=set();expected_keys=set()
  for request,sid in zip(calls,ids):
   rec=R.data['records'][sid];out=c.calculate(request['component_request'],dto);diagnostics[sid]=out
   for q in dto['schedules']:
    for security in q['output_ids']:
     for component in rec['components']:expected_keys.add((sid,security,q['period_id'],component))
   for row in out['rows']:
    key=(sid,row['security_id'],row['period_id'],row['component_id'])
    if key in keys:raise ValueError('DUPLICATE_COMPONENT_KEY')
    keys.add(key);declared=rec['component_kinds'][row['component_id']];expected_kind={'float':'float64','integer':'integer'}[declared]
    if row['scalar_kind']!=expected_kind:raise ValueError('DECLARED_COMPONENT_KIND_MISMATCH')
    if row['status']=='VALID'and(declared=='integer'and type(row['raw'])is not int or declared=='float'and type(row['raw'])is not float):raise ValueError('FINITE_RAW_REPRESENTATION_MISMATCH')
    q=next(q for q in dto['schedules']if q['period_id']==row['period_id']);signal=q['signal_at']
    if provider.aware(row['signal_available_at'])!=provider.aware(signal):raise ValueError('SIGNAL_BINDING')
    if row['route_id']!=request['component_request']['route_id']or row['parameters']!=request['component_request']['parameters']:raise ValueError('COMPONENT_ROUTE_PARAMETERS')
    call=dict(source_id=sid,security_id=row['security_id'],period_id=row['period_id'],signal_at=signal,request_id=':'.join(key))
    record=dict(source_version=request['component_request']['source_version'],project_version=request['component_request']['project_version'],parameters=request['component_request']['parameters'],context_version=c.frozen.VERSION,route_id=request['component_request']['route_id'],value_kind=declared,unit=row['output_unit'])
    result=dict(row,state={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[row['status']],raw_value=row['raw'],reason=';'.join(row['reason_codes']))
    features.append(replace(provider.make_feature(call,record,result,fingerprint),component_id=row['component_id']))
  if keys!=expected_keys:raise ValueError('COMPLETE_COMPONENT_KEYSET')
  return features,dict(version=VERSION,active_entry=b['entry'],loader_calls=1,payload_rows=len(dto['rows']),payload_bytes=len(wire),logical_input_manifest_hash=fingerprint,expected_keys=len(expected_keys),actual_keys=len(keys),component_diagnostics=diagnostics,REAL_body_reads=0,new_math_count=0,effects=0)

def calculate_210_supplied(calls,*,context_meta,load_payload):
 with LOCK,isolated():return base().calculate_210_supplied(calls,context_meta=context_meta,load_payload=load_payload)
def calculate_39_supplied(calls,*,context_headers,load_payload):
 with LOCK,isolated():return base().calculate_39_supplied(calls,context_headers=context_headers,load_payload=load_payload)
def calculate_supplied(calls,*,lane,load_payload,context_headers=None,context_meta=None):
 if lane=='FINITE135':return calculate_135_supplied(calls,context_headers=context_headers,load_payload=load_payload)
 if lane=='MONTH_FISCAL210':return calculate_210_supplied(calls,context_meta=context_meta,load_payload=load_payload)
 if lane=='CS_RF39':return calculate_39_supplied(calls,context_headers=context_headers,load_payload=load_payload)
 raise ValueError('EXPLICIT_SUPPLIED_LANE_REQUIRED')

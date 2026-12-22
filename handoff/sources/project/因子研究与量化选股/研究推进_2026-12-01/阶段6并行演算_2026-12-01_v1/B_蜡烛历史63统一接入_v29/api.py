"""Add candle61/history2 supplied lanes and defensive-copy overlay to frozen B27."""
from pathlib import Path
from contextlib import contextmanager
from dataclasses import replace
from decimal import Decimal
from copy import deepcopy
import json,hashlib,importlib.util,sys,threading
H=Path(__file__).resolve().parent;LOCK=threading.RLock();VERSION='B29_CANDLE61_HISTORICAL2_SUPPLIED_V1';ALIASES=('context','component','api','artificial_fixtures','fixtures','native','stable_project','stable_fosc','dependencies','consumer','input_checks','rickshaw_project','operators','flow_context')
def data():return json.loads((H/'bindings.json').read_text())
def canon(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def checked(r):
 p=Path(r['path']).resolve()
 if p.name=='dependency_windows.json'or p.name in ['incident_command_excerpt.txt','read_scope_incident.json']:raise ValueError('OUT_OF_BATCH_READ_SCOPE')
 b=data();allow={str(Path(x['path']).resolve()):x for x in b['public_component_pins']+b['base_pins']+b['adoptions']+[b['base_api']]}
 known=allow.get(str(p))
 if known is None:raise ValueError('NOT_EXPLICIT_PUBLIC_CODE_OR_CONTRACT')
 if (r['bytes'],r['sha256'])!=(known['bytes'],known['sha256']):raise ValueError('PUBLIC_REFERENCE_DRIFT')
 raw=p.read_bytes()
 if len(raw)!=known['bytes']or hashlib.sha256(raw).hexdigest()!=known['sha256']:raise ValueError('EXACT_PUBLIC_PIN_DRIFT')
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

def base():
 b=data()
 for p in b['base_pins']:checked(p)
 m=module('_B29_FROZEN_B27',b['base_api']);original=m.Registry
 class RegistryCopy(original):
  def request(self,sid):return deepcopy(super().request(sid))
 m.Registry=RegistryCopy
 return m
class Registry:
 def __init__(self):self.data=data()
 def request(self,sid):
  if sid not in self.data['records']:raise ValueError('NOT_NEW63_USE_EXPLICIT_EXISTING_LANE')
  return deepcopy(dict(self.data['records'][sid],execution_version=VERSION,purpose='stage6_artificial_numeric_validation'))
def Registry135():
 with LOCK,isolated():return base().Registry()
def Registry210():
 with LOCK,isolated():return base().Registry210()
def Registry39():
 with LOCK,isolated():return base().Registry39()

def calculate_63_supplied(calls,*,context_headers,load_payload):
 R=Registry()
 if type(calls)is not list or not calls or len(calls)>63:raise ValueError('SELECTED63_REQUESTS')
 ids=[q.get('component_request',{}).get('source_id')for q in calls]
 if len(ids)!=len(set(ids)):raise ValueError('UNIQUE_SOURCES')
 for sid,q in zip(ids,calls):
  if canon(q)!=canon(R.request(sid)):raise ValueError('EXACT_SOURCE_PROFILE_ROLE_PARAMETERS')
 lanes={q['lane']for q in calls};expected={k:dict(origin='ARTIFICIAL',dto='C41_DAILY_OHLC_CANDLES'if k=='CANDLE61'else'D38_ARY_HISTORICAL_REFERENCE_COHORTS')for k in lanes}
 if canon(context_headers)!=canon(expected):raise ValueError('EXACT_DISTINCT_ARTIFICIAL_DTO_HEADERS')
 with LOCK,isolated():
  b=R.data
  for ref in b['public_component_pins']+b['adoptions']:checked(ref)
  components={k:module('_B29_'+k,b['entries'][k])for k in lanes};b27=base();provider=b27.base().base().patched21()
  packet=load_payload()
  if type(packet)is not dict or set(packet)!=lanes or any(type(x)is not dict or x.get('origin')!='ARTIFICIAL'for x in packet.values()):raise ValueError('EXACT_ARTIFICIAL_LANE_PACKET')
  original_wire=canon(packet).encode()
  count=sum(len(x.get('rows',[]))+sum(len(h.get('facts',[]))for snap in x.get('snapshots',[])for h in snap.get('histories',{}).values())for x in packet.values())
  if len(original_wire)>8*1024*1024 or count>4096:raise ValueError('ARTIFICIAL_PACKET4096ROWS_8MIB')
  fingerprint=hashlib.sha256(original_wire).hexdigest();prepared={};shared=None
  if 'HISTORICAL_CS2'in lanes:shared=components['HISTORICAL_CS2'].Context(packet['HISTORICAL_CS2']);prepared['HISTORICAL_CS2']=hashlib.sha256(canon(shared.dto).encode()).hexdigest()
  if 'CANDLE61'in lanes:prepared['CANDLE61']=hashlib.sha256(canon(packet['CANDLE61']).encode()).hexdigest()
  output=[];diagnostics={};expected_keys=set();keys=set()
  for sid,q in zip(ids,calls):
   lane=q['lane'];rec=R.data['records'][sid];component=components[lane];dto=packet[lane];out=component.calculate(q['component_request'],shared if lane=='HISTORICAL_CS2'else dto);diagnostics[sid]=out
   for schedule in dto['schedules']:
    for security in schedule['output_ids'if lane=='CANDLE61'else'output_members']:
     for name in rec['components']:expected_keys.add((sid,security,schedule['period_id'],name))
   for row in out['rows']:
    name=row['component_id']if lane=='CANDLE61'else rec['components'][0];key=(sid,row['security_id'],row['period_id'],name)
    if key in keys:raise ValueError('DUPLICATE_COMPONENT_KEY')
    keys.add(key);schedule=next(s for s in dto['schedules']if s['period_id']==row['period_id']);signal=schedule['signal_at'if lane=='CANDLE61'else'signal_available_at']
    if provider.aware(signal)!=provider.aware(row['signal_available_at']):raise ValueError('OUTPUT_CLOCK_BINDING')
    request=q['component_request'];record=dict(source_version=request['source_version'],project_version=request['project_version'],parameters=request.get('parameters',{}),context_version=request.get('execution_version',request.get('context_version')),route_id=request.get('route_id',hashlib.sha256(canon(request).encode()).hexdigest()),value_kind=rec['value_kind'],unit=row['output_unit']if lane=='CANDLE61'else row['unit_basis'])
    call=dict(source_id=sid,security_id=row['security_id'],period_id=row['period_id'],signal_at=signal,request_id=':'.join(key))
    if lane=='CANDLE61':
     if row['scalar_kind']!='integer'or row['raw']is not None and type(row['raw'])is not int:raise ValueError('DECLARED_INTEGER_CANDLE_OUTPUT')
     result=dict(row,state={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[row['status']],raw_value=row['raw'],reason=';'.join(row['reason_codes']));feature=provider.make_feature(call,record,result,fingerprint)
    else:
     text=row['raw_value']
     if text is not None and type(text)is not str:raise ValueError('DECLARED_DECIMAL_TEXT_NO_FLOAT_COERCION')
     value=None if text is None else Decimal(text)
     if value is not None and not value.is_finite():raise ValueError('FINITE_DECLARED_DECIMAL')
     result=dict(source_id=sid,security_id=row['security_id'],period_id=row['period_id'],state=row['value_status'],raw_exact=text,reason=row['reason'],latest_input_available_at=row['latest_input_available_at']);feature=replace(provider.make_feature(call,record,result,fingerprint),raw_value=value)
    output.append(replace(feature,component_id=name))
  if keys!=expected_keys:raise ValueError('EXACT_COMPLETE_OUTPUT_KEYS')
  return output,dict(version=VERSION,loader_calls=1,input_rows=count,input_bytes=len(original_wire),original_input_logical_sha256=fingerprint,prepared_lane_sha256=prepared,hash_relation='Per-lane exact supplied DTO; D38 Context deepcopy does not normalize values; FeatureRows bind original full packet hash',expected_keys=len(expected_keys),actual_keys=len(keys),shared_historical_context=shared is not None,shared_memo_counts=None if shared is None else dict(history=len(shared.memo),RDcohort=len(shared.rd_memo)),component_diagnostics=diagnostics,REAL_body_reads=0,new_math_count=0,effects=0)

def calculate_supplied(calls,*,lane,load_payload,context_headers=None,context_meta=None):
 if lane=='NEW63':return calculate_63_supplied(calls,context_headers=context_headers,load_payload=load_payload)
 with LOCK,isolated():return base().calculate_supplied(calls,lane=lane,load_payload=load_payload,context_headers=context_headers,context_meta=context_meta)

"""Additive ARTIFICIAL supplied lane. Original contexts own mathematics and DTO guards."""
from pathlib import Path
from contextlib import contextmanager
from dataclasses import asdict
import json,hashlib,importlib.util,sys,threading
H=Path(__file__).resolve().parent;LOCK=threading.RLock();VERSION='SUPPLIED_CS_RF_CONTEXT_V22';PURPOSE='stage6_artificial_numeric_validation'
def canon(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def checked(r):
 p=Path(r['path']);b=p.read_bytes()
 if len(b)!=r['bytes']or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('PUBLIC_PIN_DRIFT')
 return p
@contextmanager
def isolated():
 path=sys.path[:];names=['context','component','api','artificial_fixtures','fixtures'];old={k:sys.modules.get(k)for k in names}
 try:yield
 finally:
  sys.path[:]=path
  for k,v in old.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v

def module(name,r):
 p=checked(r);s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m)
 if Path(m.__file__).resolve()!=p.resolve():raise ValueError('MODULE_PATH')
 return m
class Registry:
 def __init__(self):self.data=json.loads((H/'bindings.json').read_text())
 def request(self,sid):
  if sid in self.data['held_sources']:raise ValueError('CORE_HELD_SOURCE')
  if sid not in self.data['records']:raise ValueError('NOT_IN_39_USE_SEPARATE_210_OR_FIXED_LANE')
  return dict(self.data['records'][sid],execution_version=VERSION,origin='ARTIFICIAL',purpose=PURPOSE)

def calculate_supplied(calls,*,context_headers,load_payload):
 """One bounded in-memory DTO packet; no REAL/body file reader."""
 R=Registry()
 if type(calls)is not list or not calls or len(calls)>39:raise ValueError('CALL_COUNT_1_TO_39')
 ids=[q.get('source_id')for q in calls]
 if len(ids)!=len(set(ids)):raise ValueError('UNIQUE_SOURCE_CALLS')
 for q in calls:
  if canon(q)!=canon(R.request(q.get('source_id'))):raise ValueError('EXACT_SOURCE_ROLE_VERSION_PARAMETERS_ORIGIN_PURPOSE')
 families={q['dto_family']for q in calls}
 expected={f:dict(origin='ARTIFICIAL',frequency='monthly'if f=='CS_MONTHLY'else'daily')for f in families}
 if canon(context_headers)!=canon(expected):raise ValueError('EXACT_ARTIFICIAL_DTO_HEADERS')
 with LOCK,isolated():
  for ref in R.data['runtime_metadata_pins']:checked(ref)
  for g in R.data['groups'].values():checked(g['specs']);checked(g['receipt'])
  for r in R.data['base210'].values():checked(r)
  base=module('_B22_frozen_B21',R.data['base210']['api.py']);mods={g:module('_B22_'+g,R.data['groups'][g]['entry'])for g in {q['group']for q in calls}}
  packet=load_payload()
  if type(packet)is not dict or set(packet)!=families:raise ValueError('EXACT_DTO_PACKET_FAMILIES')
  wire=canon(packet).encode();nrows=0
  for family,dto in packet.items():
   if type(dto)is not dict or dto.get('origin')!='ARTIFICIAL':raise ValueError('ARTIFICIAL_BODY_ONLY')
   nrows+=len(dto.get('rows',[]))
   if family!='RF_DAILY'and dto.get('frequency')!=expected[family]['frequency']:raise ValueError('BODY_INPUT_FREQUENCY')
  if nrows>4096 or len(wire)>8*1024*1024:raise ValueError('ARTIFICIAL_PACKET_BUDGET4096_8MIB')
  fingerprint=hashlib.sha256(wire).hexdigest();features=[];diagnostics={};keys=set();expected_keys=set()
  for q in calls:
   sid=q['source_id'];dto=packet[q['dto_family']];m=mods[q['group']]
   schedules=dto['schedules'];signalkey='score_at'if q['group']=='RF5'else'signal_available_at'
   for s in schedules:
    for entity in s['output_ids']:expected_keys.add((sid,entity,s['period_id']))
   out=m.calculate(m.request(sid),dto);diagnostics[sid]=out
   record=dict(q,value_kind='float',context_version=m.EXECUTION if q['group']=='RF5'else m.frozen.EXECUTION_VERSION,route_id=hashlib.sha256(canon(q).encode()).hexdigest())
   for r in out['rows']:
    key=(sid,r['security_id'],r['period_id'])
    if key in keys:raise ValueError('DUPLICATE_FEATURE_KEY')
    keys.add(key)
    schedule=next(s for s in schedules if s['period_id']==r['period_id']);signal=schedule[signalkey]
    if base.aware(r['signal_available_at'])!=base.aware(signal):raise ValueError('COMPONENT_SIGNAL_BINDING')
    call=dict(source_id=sid,security_id=r['security_id'],period_id=r['period_id'],signal_at=signal,request_id=':'.join(key))
    res=dict(r,state={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[r['status']],raw_value=r['raw'],reason=';'.join(r.get('held_reasons',r.get('reasons',[])))or r.get('known_null_reason')or r.get('known_undefined_reason'),latest_input_available_at=r.get('latest_input_available_at',r.get('latest_dependency_available_at')))
    features.append(base.make_feature(call,record,res,fingerprint))
  if keys!=expected_keys:raise ValueError('COMPLETE_EXPECTED_OUTPUT_KEYS')
  return features,dict(version=VERSION,origin='ARTIFICIAL',loader_calls=1,payload_rows=nrows,payload_bytes=len(wire),logical_input_manifest_hash=fingerprint,expected_keys=len(expected_keys),actual_keys=len(keys),component_diagnostics=diagnostics,REAL_body_reads=0,actual_REAL_Stage5_calls=0,new_math_count=0,effects=0)

def calculate_210_supplied(calls,*,context_meta,load_payload):
 """Delegate unchanged B21 independently; no rerun at B22 delivery."""
 with LOCK,isolated():
  R=Registry()
  for r in R.data['base210'].values():checked(r)
  return module('_B22_existing_210',R.data['base210']['api.py']).calculate_supplied(calls,context_meta=context_meta,load_payload=load_payload)

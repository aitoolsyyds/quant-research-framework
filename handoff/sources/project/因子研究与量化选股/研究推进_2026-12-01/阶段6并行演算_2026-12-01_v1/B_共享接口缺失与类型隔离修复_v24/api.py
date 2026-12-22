"""Narrow B21/B22 boundary fixes. Frozen mathematics and modules remain on disk unchanged."""
from pathlib import Path
from contextlib import contextmanager
from dataclasses import replace
from functools import lru_cache
import json,hashlib,importlib.util,sys,threading,copy,re,datetime
H=Path(__file__).resolve().parent;LOCK=threading.RLock();ALIASES=('context','component','api','artificial_fixtures','fixtures')
def canonical(x):return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)
def checked(ref):
 p=Path(ref['path']);b=p.read_bytes()
 if len(b)!=ref['bytes']or hashlib.sha256(b).hexdigest()!=ref['sha256']:raise ValueError('PINNED_BASE_DRIFT')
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

def load(name,ref):
 p=checked(ref);sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m)
 if Path(m.__file__).resolve()!=p.resolve():raise ValueError('EXACT_MODULE_FILE')
 return m

def typed_period(s):
 if type(s)is not str:raise ValueError('STRING_PERIOD')
 if re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}',s):datetime.date.fromisoformat(s);return'YYYY-MM-DD'
 if re.fullmatch('[0-9]{4}(0[1-9]|1[0-2])',s):datetime.date(int(s[:4]),int(s[4:]),1);return'YYYYMM'
 raise ValueError('CANONICAL_DAILY_OR_MONTH_PERIOD')

def patched21():
 b=json.loads((H/'bindings.json').read_text())
 for ref in b['base_runtime_pins']:checked(ref)
 m=load('_B24_ISOLATED_21',b['B21_api']);original=m.make_feature
 def make_feature(call,record,result,input_hash):
  row=original(call,record,result,input_hash);version=record['source_version']
  if type(version)is not str:version=canonical(version)
  return replace(row,original_definition_version=version,period_convention=typed_period(call['period_id']))
 m.make_feature=make_feature
 return m

def Registry210():
 with LOCK,isolated():return patched21().Registry()
def Registry39():
 with LOCK,isolated():return load('_B24_REGISTRY39',json.loads((H/'bindings.json').read_text())['B22_api']).Registry()

def normalize_absent_fiscal(payload,records):
 """Physical absence becomes explicit unknown CACHE_GAP, never a legal source NULL/zero."""
 if type(payload)is not dict or type(payload.get('fiscal_facts'))is not list:return payload,[]
 fields={f for r in records.values()for f in r['context_fields']};out=dict(payload);facts=[];changes=[]
 for ordinal,row in enumerate(payload['fiscal_facts']):
  if type(row)is not dict or type(row.get('values'))is not dict or type(row.get('quality'))is not dict:facts.append(row);continue
  values=dict(row['values']);quality=dict(row['quality'])
  for f in sorted(fields):
   missing_value=f not in values;missing_quality=f not in quality
   if missing_value or missing_quality:
    if missing_value:values[f]=None
    quality[f]='CACHE_GAP';changes.append(dict(payload_physical_index=ordinal,field=f,missing_value=missing_value,missing_quality=missing_quality,quality='CACHE_GAP'))
  facts.append(dict(row,values=values,quality=quality))
 out['fiscal_facts']=facts;return out,changes

def calculate_210_supplied(calls,*,context_meta,load_payload):
 with LOCK,isolated():
  m=patched21();normalization=[];source_hash=[]
  def once():
   raw=load_payload();source_hash.append(hashlib.sha256(m.canonical(dict(metadata=context_meta,payload=raw)).encode()).hexdigest());out,delta=normalize_absent_fiscal(raw,m.Registry().data['records']);normalization.extend(delta);return out
  rows,receipt=m.calculate_supplied(calls,context_meta=context_meta,load_payload=once)
  receipt['adapter_boundary_version']='B24_MISSING_FISCAL_FIELD_AS_CACHE_GAP';receipt['physical_absence_normalization']=normalization;receipt['original_artificial_logical_input_sha256']=source_hash[0]if source_hash else None
  receipt['input_manifest_hash_basis']='FeatureRows hash the actual normalized prepared context; original artificial logical input hash and normalization sidecar retained'
  return rows,receipt

def calculate_39_supplied(calls,*,context_headers,load_payload):
 with LOCK,isolated():
  b=json.loads((H/'bindings.json').read_text());m=load('_B24_ISOLATED_22',b['B22_api']);original_loader=m.module;m.isolated=isolated
  def module(name,ref):
   if Path(ref['path']).resolve()==Path(b['B21_api']['path']).resolve():checked(ref);return patched21()
   return original_loader(name,ref)
  m.module=module
  rows,receipt=m.calculate_supplied(calls,context_headers=context_headers,load_payload=load_payload)
  receipt['adapter_boundary_version']='B24_PERIOD_CANONICAL_VERSION_ALIAS_ISOLATION';receipt['structured_source_versions']={q['source_id']:q['source_version']for q in calls if type(q['source_version'])is not str}
  return rows,receipt

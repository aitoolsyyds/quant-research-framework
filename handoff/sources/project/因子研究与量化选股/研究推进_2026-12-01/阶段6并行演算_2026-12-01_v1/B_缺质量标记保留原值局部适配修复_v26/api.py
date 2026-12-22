"""Quality-key-only delta over frozen B24; no mathematical or other metadata changes."""
from pathlib import Path
import json,importlib.util,sys
H=Path(__file__).resolve().parent

def base():
 b=json.loads((H/'bindings.json').read_text())
 p=Path(b['base_api']['path']);raw=p.read_bytes();import hashlib
 for ref in [b['base_api'],b['base_bindings']]:
  data=Path(ref['path']).read_bytes()
  if len(data)!=ref['bytes']or hashlib.sha256(data).hexdigest()!=ref['sha256']:raise ValueError('FROZEN_B24_DRIFT')
 s=importlib.util.spec_from_file_location('_B26_frozen_B24',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
 original=m.normalize_absent_fiscal
 def normalize(payload,records):
  prepared,changes=original(payload,records)
  for change in changes:
   i=change['payload_physical_index'];f=change['field'];source=payload['fiscal_facts'][i]['values']
   if change['missing_quality']:
    # Non-VALID prepared cells must not contain a numerical value. Original input is untouched.
    prepared['fiscal_facts'][i]['values'][f]=None
    change.update(original_value_present=f in source,prepared_value_quarantined=True,original_value_reference=dict(input_hash_field='original_artificial_logical_input_sha256',payload_physical_index=i,field=f),reason='QUALITY_ABSENT_UNKNOWN_NOT_SOURCE_NULL')
  return prepared,changes
 m.normalize_absent_fiscal=normalize
 return m

def Registry210():return base().Registry210()
def Registry39():return base().Registry39()
def calculate_210_supplied(calls,*,context_meta,load_payload):
 rows,receipt=base().calculate_210_supplied(calls,context_meta=context_meta,load_payload=load_payload)
 receipt['adapter_boundary_version']='B26_ABSENT_QUALITY_QUARANTINE_NONE_CACHE_GAP'
 return rows,receipt

def calculate_39_supplied(calls,*,context_headers,load_payload):
 # Exact frozen B24 period/version/alias path. No replacement or mathematical copying.
 return base().calculate_39_supplied(calls,context_headers=context_headers,load_payload=load_payload)

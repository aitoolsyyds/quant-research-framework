"""Only effective C81 metadata entry v2.1: exact signed receipt overlay, no math."""
from pathlib import Path
import json,hashlib,importlib.util
H=Path(__file__).resolve().parent

def checked(b):
 p=Path(b['path'])
 if p.stat().st_size!=b['bytes']or hashlib.sha256(p.read_bytes()).hexdigest()!=b['sha256']:raise ValueError('EFFECTIVE_ENTRY_BINDING_CHANGED')
 return p
pins=json.loads((H/'interface_bindings.json').read_text());basepath=checked(pins['frozen_base_entry']);sp=importlib.util.spec_from_file_location('_c81_metadata_base_v2',basepath);base=importlib.util.module_from_spec(sp);sp.loader.exec_module(base)
class Catalog(base.Catalog):
 def __init__(self):
  super().__init__();sources=json.loads(checked(pins['sources']).read_text());variants=json.loads(checked(pins['variants']).read_text());self.sources={r['source_id']:r for r in sources['entries']};self.variants={(r['source_id'],r['variant_key']):r for r in variants['variants']}
  if len(self.sources)!=81 or len(self.variants)!=489:raise ValueError('EXACT81_489_REQUIRED')
  self._check(pins['acceptance_ledger'])
 def resolve(self,source_id,source_version,variant_key,*,implementation_version=None):
  r=super().resolve(source_id,source_version,variant_key,implementation_version=implementation_version)
  if not isinstance(r['case_acceptance'],list)or not r['case_acceptance']:raise ValueError('EXACT_SIGNED_RECEIPT_REQUIRED')
  for b in r['case_acceptance']:self._check(b)
  return r

"""Strict metadata resolver only. Never imports kernels, reads packets or executes math."""
from pathlib import Path
import json,hashlib
class Catalog:
 def __init__(self,path,expected_sha256):
  raw=Path(path).read_bytes()
  if hashlib.sha256(raw).hexdigest()!=expected_sha256:raise ValueError('CATALOG_BINDING_MISMATCH')
  j=json.loads(raw);self.entries={x['source_id']:x for x in j['exact81']}
  if len(self.entries)!=81:raise ValueError('EXACT81_REQUIRED')
 def resolve(self,source_id,source_version,variant_key,*,project_lane=None,require_controller_acceptance=True):
  if source_id not in self.entries:raise ValueError('EXACT_SOURCE_ID_NOT_BOUND')
  r=self.entries[source_id]
  if source_version!=r['source_version']:raise ValueError('EXACT_SOURCE_VERSION_REQUIRED')
  if variant_key not in {x['variant_key']for x in r['variants']}:raise ValueError('EXACT_VARIANT_KEY_REQUIRED')
  if r.get('project_lane')!=project_lane:raise ValueError('EXPLICIT_CURRENT_PROJECT_LANE_REQUIRED')
  if require_controller_acceptance and r['status']!='CONTROLLER_ACCEPTED_SCOPED_CASE':raise ValueError('CONTROLLER_ACCEPTANCE_PENDING')
  for b in [r['current_call']['module'],r['contract']]:
   p=Path(b['path'])
   if p.stat().st_size!=b['bytes']or hashlib.sha256(p.read_bytes()).hexdigest()!=b['sha256']:raise ValueError('BOUND_CALL_CONTRACT_CHANGED')
  return r # metadata only; no authorisation to load inputs, call kernels or replay old runners

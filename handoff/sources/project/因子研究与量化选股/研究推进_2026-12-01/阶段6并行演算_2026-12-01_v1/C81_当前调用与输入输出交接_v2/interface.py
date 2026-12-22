"""The one effective C81 route resolver. Metadata only, never a math/data executor."""
from pathlib import Path
import json,hashlib,copy
H=Path(__file__).resolve().parent
class Catalog:
 def __init__(self):
  pins=json.loads((H/'interface_bindings.json').read_text());self._verified={}
  self._check(pins['sources']);self._check(pins['variants']);s=json.loads(Path(pins['sources']['path']).read_text());v=json.loads(Path(pins['variants']['path']).read_text())
  self.sources={r['source_id']:r for r in s['entries']};self.variants={(r['source_id'],r['variant_key']):r for r in v['variants']}
  if len(self.sources)!=81 or len(self.variants)!=489:raise ValueError('EXACT81_489_REQUIRED')
 def _check(self,b):
  p=Path(b['path']);st=p.stat();key=(str(p),b['bytes'],b['sha256'],st.st_size,st.st_mtime_ns)
  if key in self._verified:return
  if st.st_size!=b['bytes']or hashlib.sha256(p.read_bytes()).hexdigest()!=b['sha256']:raise ValueError('BOUND_ARTIFACT_OR_CONFIG_CHANGED')
  self._verified[key]=True
 def resolve(self,source_id,source_version,variant_key,*,implementation_version=None):
  if source_id not in self.sources:raise ValueError('EXACT_SOURCE_ID_NOT_BOUND')
  source=self.sources[source_id]
  if source_version!=source['source_version']:raise ValueError('EXACT_SOURCE_VERSION_REQUIRED')
  key=source_id,variant_key
  if key not in self.variants:raise ValueError('EXACT_VARIANT_KEY_REQUIRED')
  r=self.variants[key]
  if not r['accepted_default']:raise ValueError('CONTROLLER_ACCEPTANCE_REQUIRED')
  if implementation_version is not None and implementation_version!=r['implementation_version']:raise ValueError('UNACCEPTED_IMPLEMENTATION_VERSION')
  for b in [r['calculation_function']['module'],r['configuration'],r['case_metadata_artifact'],r['numeric_output_artifact'],*r['effective_configuration_overlays']]:self._check(b)
  # No importlib, input reader, evaluate or dataframe in this resolver.
  return copy.deepcopy(r)

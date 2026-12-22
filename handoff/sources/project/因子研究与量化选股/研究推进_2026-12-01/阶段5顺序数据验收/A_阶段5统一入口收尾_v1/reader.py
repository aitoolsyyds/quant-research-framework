"""Final thin14-table dispatcher. Arrow exact values; no data copy/new engine."""
from common_final import *
from unified_reader import PublicReader as FoundationReader
from generation_reader import GenerationReader
import pyarrow as pa

class Stage5Reader:
 def __init__(self,catalog=None):
  self.catalog=read_json(catalog or HERE/'catalog.json');self.foundation=FoundationReader();self._guard=None;self.g6=GenerationReader(self.catalog['G6_quality_registry']['path'])
  checked(self.catalog['G6_quality_registry'])
 def entry(self,table):
  if table not in self.catalog['tables']:raise ValueError('unregistered table')
  e=self.catalog['tables'][table]
  for b in e['metadata_bindings']:checked(b)
  if e['status']!='COMPLETE':raise RuntimeError('table incomplete')
  return e
 def iter_facts(self,table,fields,**kwargs):
  e=self.entry(table);route=self.g6 if e['route']=='active_G6_quality' else self.foundation
  for b in route.iter_facts(table,fields,**kwargs):
   md=dict(b.schema.metadata or {});md.update({b'stage5_unified_version':VERSION.encode(),b'unit_catalog_version':self.catalog['version'].encode(),b'quality_route':e['quality_version'].encode(),b'not_factor_acceptance':b'TRUE'});yield b.replace_schema_metadata(md)
 def read_facts(self,table,fields,*,max_rows,max_bytes,**kwargs):
  chunks=list(self.iter_facts(table,fields,max_total_rows=max_rows,max_total_bytes=max_bytes,**kwargs));return pa.concat_tables(chunks) if chunks else pa.table({f:pa.array([]) for f in fields})
 def field_contracts(self,table,fields=None):
  self.entry(table);allfields=read_json(HERE/'fields_303.json');found=[x for x in allfields if x['table']==table and (fields is None or x['source_field'] in fields)]
  if fields is not None and {x['source_field'] for x in found}!=set(fields):raise ValueError('unknown source field;derived metadata is a separate reader projection')
  return found
 def quality_directory(self,table):
  return self.entry(table)['quality_directory']
 def iter_quality(self,table,kind,columns,**kwargs):
  e=self.entry(table)
  if e['route']!='active_G6_quality':raise ValueError('heterogeneous G1/G3/G4/G5 sidecar schemas; use explicit whitelisted quality_directory,not a guessed commonwide table')
  yield from self.g6.iter_sidecar(table,kind,columns,**kwargs)
 def qc(self,table):
  e=self.entry(table)
  if e['route']=='active_G6_quality':return self.g6.qc(table)
  if not e['quality_directory'].get('field_QC_parts'):raise NotImplementedError('G2 uses signed purpose-field masks; no generic aggregate QC contract; see quality_directory')
  from collections import Counter
  out={}
  for b in e['quality_directory'].get('field_QC_parts',[]):
   for f,c in read_json(checked(b)).items():out.setdefault(f,Counter()).update(c)
  return {f:dict(c) for f,c in out.items()}
 def require_sql_exact(self,table,fields):
  contracts=self.field_contracts(table,fields)
  if any(x['SQL_support']=='ARROW_ONLY_DECIMAL256' for x in contracts):raise TypeError('Decimal256 cannot silently map to DOUBLE; use Stage5Reader Arrow exact projection')
  raise NotImplementedError('Existing research.duckdb retained unchanged; no final-typed SQL views claimed by this release. Use Arrow current catalogue.')

 def use_guard(self):
  if self._guard is None:
   import importlib.util,sys
   b=read_json(HERE/'guard_binding.json')
   if b['status']!='CONTROLLER_COMPONENT_ACCEPTED_EXPLICIT_RUNTIME_BINDING':raise RuntimeError('guard not adopted')
   code=checked(b['code']);checked(b['release_bindings']);checked(b['controller_component_receipt'])
   loader=importlib.util.spec_from_file_location('stage5_pinned_B_guard_'+b['code']['sha256'][:12],code);module=importlib.util.module_from_spec(loader);sys.modules[loader.name]=module;loader.loader.exec_module(module)
   self._guard=module.UseGuard(binding_path=b['release_bindings']['path'])
  return self._guard
 def guard_identity(self):
  return self.use_guard().identity()
 def check_use(self,*args,**kwargs):
  return self.use_guard().check(*args,**kwargs)
 def read_for_use(self,*args,**kwargs):
  """Consumption preflight: returns a Decision/contract, never factor values.

  Current candidate has no overall signoff, so no stage6 use is released.
  Raw normalized data projection remains iter_facts/read_facts.
  """
  return self.use_guard().require(*args,**kwargs)
 def validate_money_handoff(self,binding):
  return self.use_guard().validate_money_binding(binding)

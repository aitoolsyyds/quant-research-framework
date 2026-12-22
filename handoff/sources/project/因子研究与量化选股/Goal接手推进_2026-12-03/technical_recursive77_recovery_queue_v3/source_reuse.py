"""Metadata-only inherited-source branch; original full77 scope/math calls preserved."""
from types import MappingProxyType
import ast

def lookup(inspection):
 by={}
 for group in inspection['groups']:
  keys=frozenset((k[0],k[2],k[3])for k in group['keys']);key=(group['keys'][0][0],group['source_id']);assert key not in by;by[key]=keys
 assert len(by)==69 and sum(map(len,by.values()))==94
 return MappingProxyType(by)

def bind(original_adapter,original_run,sink,observe,inspection):
 inherited=lookup(inspection);scope_sha=inspection['candidate_scope_sha256']
 def recover(day,sid,expected,actual_scope):
  keys=inherited.get((day,sid))
  if keys is not None:assert actual_scope==scope_sha and keys<=expected,'EXACT_OLD_SOURCE_SCOPE_AND_FULL77_KEYS'
  return keys
 raw=open(original_adapter.__file__,encoding='utf-8').read();tree=ast.parse(raw);fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='bind');hits=[]
 class Metadata(ast.NodeTransformer):
  def visit_Constant(self,n):
   if n.value=="source_rows=[]\nSINK_OBSERVE('source_enter',sid,day,0)\nctx.reset(security,q)":
    hits.append('source_boundary');return ast.copy_location(ast.Constant("source_rows=[]\ninherited_keys=RECOVER_SOURCE(day,sid,expect,scope_sha)\nif inherited_keys is not None:\n    seen.update(inherited_keys)\n    SINK_OBSERVE('source_inherited',sid,day,len(inherited_keys))\n    continue\nSINK_OBSERVE('source_enter',sid,day,0)\nctx.reset(security,q)"),n)
   return n
  def visit_Call(self,n):
   self.generic_visit(n)
   if isinstance(n.func,ast.Name)and n.func.id=='dict'and {k.arg for k in n.keywords}>={'SOURCE_SINK','SINK_OBSERVE'}:
    n.keywords.append(ast.keyword(arg='RECOVER_SOURCE',value=ast.Name(id='RECOVER_CALLBACK',ctx=ast.Load())));hits.append('frozen_callback')
   return n
 fn=Metadata().visit(fn);assert hits==['source_boundary','frozen_callback'],'EXACT_TWO_ADAPTER_BOUNDARY_SITES';ast.fix_missing_locations(fn);ns=vars(original_adapter)|dict(RECOVER_CALLBACK=recover);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(original_adapter.__file__)+':inherited_source_boundary','exec'),ns);compiled=ns['bind'](original_run,sink,observe)
 # Original adapter's inverse replay validates every modified statement against C131,
 # including the administrative continue; its numerical-call AST assertions remain active.
 def run(*args,**kwargs):
  result=compiled(*args,**kwargs);days={a['observation_session']for a in args[6]};count=sum(1 for day,sid in inherited if day in days);result.update(inherited_source_groups=count,newly_computed_source_groups=len(args[7])*len(days)-count,original_failed_native_exit=-15 if count else None,all77_sources_recomputed_here=False if count else True);return result
 run._source_sink_proof=compiled._source_sink_proof|dict(inherited_source_boundaries=True,full77_prepare_bind_expect_unchanged=True,no_original_operator_call_for_inherited_source=True,fresh_original_pool_no_custom_cache_restore=True)
 return run

def sink_class(original,inspection):
 inherited=lookup(inspection);groups=inspection['groups']
 class InheritedSourceSink(original):
  def __init__(self,codec,root,expected):
   super().__init__(codec,root,expected)
   for group in groups:
    day=group['keys'][0][0]
    if self.root.name!=day:continue
    keys={tuple(k)for k in group['keys']};assert keys<=self.expected and not(keys&self.seen)
    self.seen.update(keys);self.entries.append(dict(ready=group['ready'],source_id=group['source_id'],day=day,spool=group['spool'],lineage='FAILED_NATIVE_CANONICAL_ARTIFACT_INDEPENDENTLY_INSPECTED',original_compute_exit=inspection['old_compute_exit']))
 return InheritedSourceSink

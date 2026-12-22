"""Exact private-source metadata/locator changes; numerical bodies are preserved."""
import ast,copy,importlib.util,sys
from types import FunctionType,SimpleNamespace
from context import source_refs,checked,need,PROFILE,ALLOWED,ns2_locator,AXES,digest
PATCHES={
 'bridge':[("row['source_namespace_id']!=1","row['source_namespace_id']!=2"),("prefix = 'A61_REAL' if origin == 'REAL' else 'SYNTHETIC_A61'","prefix = 'A61_REAL:NS2' if origin == 'REAL' else 'SYNTHETIC_A61:NS2'"),("locator=prefix+':P:'+':'.join(map(str,original))","locator=_ns2_locator(row,origin)")],
 'prepare':[("expected_prefix='A61_REAL:P:' if self.origin==REAL else 'SYNTHETIC_A61:P:'","expected_prefix='A61_REAL:NS2:P:' if self.origin==REAL else 'SYNTHETIC_A61:NS2:P:'"),("loc=self.locator_prefix+'P:'+':'.join(pieces[-3:])+':'+field","loc=self.locator_prefix+'P:'+':'.join(pieces[-8:])+':'+field"),("loc=self.locator_prefix+'OPEN_CACHE_GAP:'+':'.join(pieces[-3:])","loc=self.locator_prefix+'OPEN_CACHE_GAP:'+':'.join(pieces[-8:])")],
 'recursive':[("native_security_id=native,source_namespace_id=1,input_frequency='daily'","native_security_id=native,source_namespace_id=boundary.namespace,input_frequency='daily'")]}

def text_function(key,name,owner=None):
 ref=source_refs()[key];path=checked(ref);raw=path.read_text();nodes=ast.parse(raw).body
 if owner:nodes=next(n.body for n in nodes if isinstance(n,ast.ClassDef)and n.name==owner)
 node=next(n for n in nodes if isinstance(n,ast.FunctionDef)and n.name==name);return ast.get_source_segment(raw,node),str(path)
def compile_private(key,name,globals_,owner=None,patchkind=None):
 code,path=text_function(key,name,owner)
 for old,new in PATCHES[patchkind or key]:need(code.count(old)==1,'EXACT_PATCH_SITE:'+old);code=code.replace(old,new)
 ns=dict(globals_);exec(compile(code,path+':private_ns2_input_metadata_only','exec'),ns);return ns[name]
def load_source(key):
 ref=source_refs()[key];p=checked(ref);sp=importlib.util.spec_from_file_location('_ns2_source_'+key,p);m=importlib.util.module_from_spec(sp);sys.modules[sp.name]=m;sp.loader.exec_module(m);return m

class ScopedAPI:
 def __init__(self,api,context,native):
  need(type(native)is int and native in ALLOWED and api.origin==context.origin,'EXACT_API_ORIGIN_NATIVE');self._api=api;self._ctx=context;self._native=native
  self.locator_prefix=api.locator_prefix+'NS2:'
  fn=compile_private('native_api','prepare',api.prepare.__func__.__globals__,owner='NativeAPI',patchkind='prepare');self._prepare=FunctionType(fn.__code__,fn.__globals__)
 def __getattr__(self,k):return getattr(self._api,k)
 def prepare(self,pid,calendar,observed,opens,*,provenance):
  self._ctx.require_execution();need(pid==self._native,'NO_CROSS_NATIVE_PROXY')
  for d,r in observed.items():
   parts=r['locator'].split(':');need(len(parts)==11 and parts[:3]==(['A61_REAL','NS2','P']if self.origin=='REAL'else['SYNTHETIC_A61','NS2','P']),'NS2_TYPED_LOCATOR_SHAPE')
   axes=[int(v)for v in parts[-8:]];need(axes[0]==2 and axes[1]==pid,'NS2_LOCATOR_NATIVE_NAMESPACE')
   fact=self._ctx.rows[pid,d.isoformat()];need(r.get('ns2_role_audit_sha256')==self._ctx.source_role_sha and r.get('ordinary_evidence_uris')==fact['ordinary_evidence_uris'],'KEEP_ROW_ROLE_EVIDENCE')
  return self._prepare(self,pid,calendar,observed,opens,provenance=provenance)

def bridge(context):
 original=load_source('bridge');fn=compile_private('bridge','cache_rows',dict(vars(original),_ns2_locator=ns2_locator))
 def cache_rows(rows,native,windows,api,*,origin):
  context.require_execution();need(origin==context.origin==api.origin,'NS2_BRIDGE_ORIGIN');context.qa(rows,native,windows[1]);observed,opening=fn(rows,native,windows,api,origin=origin)
  for d,r in observed.items():
   fact=context.rows[native,d.isoformat()];r.update(ns2_role_audit_sha256=context.source_role_sha,ordinary_evidence_uris=fact['ordinary_evidence_uris'])
  return observed,opening
 return SimpleNamespace(cache_rows=cache_rows)

def tag_rows(rows,context,native):
 for r in rows:
  need(native in ALLOWED and r['security_id']==f'SHARADAR:{native}'and r.get('source_namespace_id')in[None,2],'NO_HIDDEN_NS1_OUTPUT_METADATA')
  r.update(source_namespace_id=2,input_namespace_profile=PROFILE,source_role_audit_sha256=context.source_role_sha,source_input_acceptance_sha256=context.acceptance_ref['sha256'])
  if r.get('seed_identity')is not None:
   # Keep intrinsic numerical seed/certificates unmodified. Add an explicit outer
   # binding to namespace2; existing candidate_scope already hashes NS2Boundary.
   binding=dict(namespace=2,native=native,profile=PROFILE,intrinsic_seed_identity_sha256=r['seed_identity_sha256'],source_role_audit_sha256=context.source_role_sha,source_input_acceptance_sha256=context.acceptance_ref['sha256'])
   r['namespace2_seed_identity_binding']=binding;r['namespace2_seed_identity_binding_sha256']=digest(binding)
 return rows

def recursive(context):
 original=load_source('recursive');fn=compile_private('recursive','run',dict(vars(original),boundary_anchor=context.anchor))
 def run(api,boundary,*a,**kw):
  context.require_execution();return tag_rows(fn(api,boundary,*a,**kw),context,boundary.native_id)
 return run

def bind_annual(original_annual,original_producer,context):
 """Factory only. REAL execution cannot pass without later ROOT profile adoption."""
 from context import NS2Boundary
 from checkpoint import checkpoint
 def frozen_base():
  base=original_producer.frozen_base();runtime=base.runtime
  def scoped_runtime(req):
   native=context.validate_request(req);batch,codec,rt,frame=runtime(req);core,plan,api,oldbridge,oldcp,sources=rt;api=ScopedAPI(api,context,native)
   class Prefix(batch.NativePrefix):
    def rows(self,*a,**kw):return tag_rows(super().rows(*a,**kw),context,self.native)
   batch=SimpleNamespace(NativePrefix=Prefix)
   return batch,codec,(core,plan,api,bridge(context),checkpoint(oldcp,context),sources),frame
  # base is the original producer's private module, never the global ns1 module.
  base.runtime=scoped_runtime;return base
 def clip(*a,**kw):
  from dataclasses import replace
  view,slots,visible,opens=original_producer.clip(*a,**kw)
  if view.earliest_observed_date is None:view=replace(view,first_common_physical_identity=None)
  return view,slots,visible,opens
 producer=SimpleNamespace(**{k:getattr(original_producer,k)for k in['KEY','STC_PROFILE']},D74Boundary=NS2Boundary,frozen_base=frozen_base,frame_boundary=context.frame_boundary,recursive_dispatch=lambda base:recursive(context),clip=clip,digest=original_producer.digest)
 ns=dict(original_annual.run.__globals__,PRODUCER=producer)
 fn=FunctionType(original_annual.run.__code__,ns,original_annual.run.__name__,original_annual.run.__defaults__,original_annual.run.__closure__);fn.__kwdefaults__=original_annual.run.__kwdefaults__
 def run(req,out,**kw):
  context.require_execution();native=context.validate_request(req);need(set(kw['targets'])=={native},'ONLY_EXACT_NS2_NATIVE_TARGETS_NO_NS1_OR_OTHER_NATIVE');return fn(req,out,**kw)
 return run

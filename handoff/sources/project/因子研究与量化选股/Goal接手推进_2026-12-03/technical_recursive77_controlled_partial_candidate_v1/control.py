"""Source-boundary partial only; no formula CLI and no original source rewrite."""
from pathlib import Path
from types import FunctionType
import json,importlib.util,time,math,ast
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'technical_recursive77_block_queue_v1'
def doc(p):return json.loads(Path(p).read_text())
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);__import__('sys').modules[n]=m;s.loader.exec_module(m);return m
class ControlledPartial(BaseException):pass
class Boundary:
 def __init__(self,day,sink,observer,scope_sha):
  self.p=doc(H/'PLAN.json');assert len(self.p['full_sources'])==77 and len(set(self.p['full_sources']))==77
  self.day=day;self.sink=sink;self.observer=observer;self.scope_sha=scope_sha;self.saved=[];self.released=[]
 def save_source(self,sid,day,rows):
  assert day==self.day and sid==self.p['full_sources'][len(self.saved)],'ORIGINAL77_SOURCE_ORDER'
  assert len(rows)==self.p['component_counts'][sid] and all(r['candidate_scope_sha256']==self.scope_sha for r in rows),'FULL_SOURCE_COMPONENTS_AND_UNCHANGED_FULL77_SCOPE'
  self.sink(sid,day,rows);self.saved.append(sid)
 def observe(self,stage,sid,day,count):
  self.observer(stage,sid,day,count)
  if stage=='source_released':
   assert day==self.day and len(self.released)<len(self.saved) and sid==self.saved[len(self.released)],'ONLY_AFTER_SINK_AND_ORIGINAL_RELEASE'
   self.released.append(sid)
   if len(self.released)==69:
    assert self.released==self.p['first_sources']and sum(self.p['component_counts'][s]for s in self.released)==94
    raise ControlledPartial('EXACT_ORIGINAL69_SOURCES94_KEYS_PERSISTED_RELEASED')
 def partial(self):
  assert self.saved==self.released==self.p['first_sources'],'NO_PARTIAL_ON_ERROR_OR_INCOMPLETE_SOURCE'
  return dict(status='CONTROLLED_PARTIAL69_SOURCE94_NOT_FULL107_OR_COMPUTE_SUCCESS',day=self.day,sources=self.saved,keys=94,remaining_sources=self.p['last_sources'],remaining_keys=13,candidate_scope_sha256=self.scope_sha,complete=False,producer_success=False,full107_terminal=False,formal_credit=0)

def invoke(full77_call,boundary,save_partial,charge_finally):
 """Caller retains original using_reuse/77-source call. Partial unwinds original contexts first."""
 start=time.monotonic();outcome='ERROR'
 try:
  full77_call() # never called by this module CLI; production binding still pending ROOT review
  outcome='FULL_RETURN';raise AssertionError('FIRST69_STAGE_CANNOT_CLAIM_FULL107')
 except ControlledPartial:
  result=boundary.partial();save_partial(result);outcome='CONTROLLED_PARTIAL';return result
 finally:charge_finally(dict(outcome=outcome,observed_wall_seconds=max(0,time.monotonic()-start),full_compute_success=False))

def original_remaining(scope,plan,kind,api=None):
 assert kind in ['compute','storage','merge'],'EXACT_ORIGINAL_PHASE_KIND'
 B=api or load(Q/'api.py','_controlled_partial_exact_original_q');assert B.H==Q and B.H.resolve()==Q.resolve(),'EXACT_ORIGINAL_TIME_OWNER'
 assert Path(scope).is_relative_to(Q/'scopes'/plan['id']),'EXACT_ORIGINAL_BLOCK_SCOPE'
 T=load(Q/'time_budget.py','_controlled_partial_original_time_budget')
 fn=FunctionType(T.remaining.__code__,T.remaining.__globals__|dict(api=B),T.remaining.__name__,T.remaining.__defaults__,T.remaining.__closure__)
 if plan['id']=='block_240' and kind!='compute':
  original=G/'technical_recursive77_dec13_orphan_storage_v2/run.py';raw=original.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='remaining')
  ns=dict(FunctionType=FunctionType,B=B,T=T,H=original.parent);exec(compile(ast.get_source_segment(raw,node),str(original)+':exact_original_charge_function','exec'),ns);base=ns['remaining'](Path(scope),plan,kind)
  assert base['already_used_seconds']+1e-6>=209.168957083137,'REAL_PRIOR_ORPHAN_STORAGE_CHARGE_CANNOT_VANISH'
 else:base=fn(Path(scope),plan,kind)
 assert base['original_block']==plan['id']and base['lane']==('compute'if kind=='compute'else'storage')and base['original_limit_seconds']==7200 and base['remaining_seconds']>0
 return base

def add_charges(base,charges):
 used=base['already_used_seconds'];seen=set()
 for c in charges:
  assert c['original_block']==base['original_block']and c['lane']==base['lane'] and c['id']not in seen,'PRECISE_SHARED_BLOCK_LANE_CHARGE';seen.add(c['id']);x=c['seconds'];assert type(x)in[int,float]and math.isfinite(x)and x>=0;used+=x
 left=7200-used;assert left>0,'ORIGINAL_BLOCK_LANE7200_EXHAUSTED';return base|dict(already_used_seconds=used,remaining_seconds=left)

def classify_native(exit,result):
 assert type(exit['native_exit'])is int and exit['source']=='OWN_SUBPROCESS_WAIT'
 assert exit['native_exit']==0 and exit['reason']is None,'FAILED_NATIVE_CANNOT_BE_CONTROLLED_PARTIAL'
 assert type(exit['peak_sampled_rss'])is int and 0<=exit['peak_sampled_rss']<=1<<30,'PARTIAL_NATIVE_RESOURCE_CAP_REQUIRED'
 assert result['status']=='CONTROLLED_PARTIAL69_SOURCE94_NOT_FULL107_OR_COMPUTE_SUCCESS'and result['keys']==94 and result['complete']is False and result['producer_success']is False
 return 'PARTIAL_SOURCE_ONLY_REQUIRES_INDEPENDENT_ADOPTION_NOT_FULL_RESULT'


def bind_first69(original_run,boundary):
 """Unchanged original full77 adapter, only source-released observer can yield."""
 adapter=load(G/'technical_recursive_source_sink_candidate_v1/adapter.py','_controlled_exact_original_full77_sink_adapter')
 fn=adapter.bind(original_run,boundary.save_source,boundary.observe)
 assert fn._source_sink_proof['inverse_ast_exact']and fn._source_sink_proof['full77_guard_unchanged']
 return fn

def bind_remaining8(original_run,sink,observe,inspection):
 p=doc(H/'PLAN.json');assert set(g['source_id']for g in inspection['groups'])==set(p['first_sources'])and inspection['keys']==94 and inspection['remaining_sources']==p['last_sources'],'EXACT_FIXED69_PLUS8_PROTOCOL'
 reuse=load(G/'technical_recursive77_recovery_queue_v3/source_reuse.py','_controlled_exact_original69_source_reuse');reuse.lookup(inspection)
 adapter=load(G/'technical_recursive_source_sink_candidate_v1/adapter.py','_controlled_exact_remaining_full77_adapter')
 return reuse.bind(adapter,original_run,sink,observe,inspection)

"""No market/formulas: simulate actual Engine/API and closure/method ownership."""
import gc,weakref
from types import SimpleNamespace,MethodType,FunctionType
from lifecycle import collected_generator
prepared_refs=[];view_refs=[];emitted=[]

def plain_result(self,value):return dict(value=value,dependency_locators=['ARTIFICIAL:LOCATOR'])
def original_kernel(value):return result(value)
class Prepared:
 def __init__(self,api):
  self.api=api;self.packet={'rows':bytearray(1024*1024)};self._gate_seals={}
  ctx=SimpleNamespace(gate_cache={},time=SimpleNamespace(),session_timeline=('ARTIFICIAL',))
  ctx.time.load_sessions=lambda path=None:(ctx.session_timeline,None)
  original=lambda deps,score,**kw:dict(known=True)
  def memo(dependencies,score,*,purpose,route_id):
   key=tuple(dependencies),score,purpose,route_id
   if key not in ctx.gate_cache:
    entry=original(dependencies,score,purpose=purpose,route_id=route_id);ctx.gate_cache[key]=entry;self._gate_seals[key]='ARTIFICIAL_HASH'
   return ctx.gate_cache[key]
  ctx.time.evaluate_time=memo;self._rf=ctx;prepared_refs.append(weakref.ref(self))
class MonthView:
 def __init__(self,prepared):
  self.prepared=prepared;self.result=MethodType(plain_result,self)
  self.mc=SimpleNamespace(calculate=self.calculate)
  self.month_kernel=FunctionType(original_kernel.__code__,dict(original_kernel.__globals__,result=self.result))
  view_refs.append(weakref.ref(self))
 def calculate(self,value):return self.month_kernel(value)
class API:
 def __init__(self):self.code=SimpleNamespace();self.catalog={'ARTIFICIAL':{}}
 def prepare(self,packet):return Prepared(self)
 def bind(self,prepared):return dict(hash='ARTIFICIAL',keys=[1,2])
 def calculate(self,prepared,scope):
  out=[]
  for i in scope['keys']:
   engine=MonthView(prepared);out.append(engine.calculate(i))
  prepared._rf.time.evaluate_time(['ARTIFICIAL'],1,purpose='test',route_id='test')
  return out
class Engine:
 def __init__(self):self.api=API();self.catalog=self.api.catalog
 def prepared(self):return self.api.prepare({})
 def calculate(self,fail=False):
  ctx=self.prepared();scope=self.api.bind(ctx);all_rows=self.api.calculate(ctx,scope)
  for row in all_rows:emitted.append(row);yield row
  if fail:raise ValueError('ORIGINAL_FAILURE_PRESERVED')

old_enabled=gc.isenabled();gc.disable();engine=Engine();events=[]
try:
 # Keep Engine/API and emitted serializable rows alive, exactly the holders of
 # interest. An unwrapped exhausted generator leaves only the closure cycles.
 g=engine.calculate();baseline=list(g);assert prepared_refs[-1]()is not None
 assert g.gi_frame is None and not any('ctx'in vars(holder)for holder in [engine,engine.api])
 gc.collect(2);assert prepared_refs[-1]()is None and all(r()is None for r in view_refs)
 wrapped=collected_generator(engine.calculate,events)
 for _ in range(4):
  out=list(wrapped());assert out[0]is emitted[-2]and out[1]is emitted[-1]
  assert prepared_refs[-1]()is None and all(r()is None for r in view_refs)
 assert len(events)==4 and all(x['completed']for x in events)
 g=wrapped(True);next(g);next(g)
 try:next(g)
 except ValueError as e:assert str(e)=='ORIGINAL_FAILURE_PRESERVED'
 else:raise AssertionError('ERROR_SWALLOWED')
 assert events[-1]['completed']is False
 # Exception traceback may still root original frame during wrapper finally;
 # after propagation the stopped invocation can be collected normally.
 gc.collect(2);assert prepared_refs[-1]()is None
 g=wrapped();next(g);g.close();gc.collect(2);assert prepared_refs[-1]()is None and events[-1]['completed']is False
 assert engine.api is not None and engine.catalog # long-lived owners unchanged
finally:
 if old_enabled:gc.enable()
print('PASS real-shaped RF memo/load_sessions + MonthView MethodType/FunctionType cycles; live Engine/API/rows; exhaustion/error/partial close and row identity')

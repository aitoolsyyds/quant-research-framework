"""REAL033 original-key boundary; frozen exact-ratio arithmetic core unchanged."""
from runtime import Runtime
from fractions import Fraction
class NativeRuntime(Runtime):
 def __init__(self):
  super().__init__();prior=self.c.Special.value;core=self.c.CORE33
  def value(op,sid,p,t):
   if sid!='033':return prior(op,sid,p,t)
   def ratio(q):
    o=op.get(q,t,'open');c=op.get(q,t,'close');return None if o is None or c is None else (o,c)
   def source_rank(vs):
    rows=[dict(security_id=q,open=None if v is None else float(v[0]),close=None if v is None else float(v[1]),input_ready=v is not None,invalid_reason='KNOWN_UNDEFINED' if v is None else None) for q,v in vs.items()]
    return {r['security_id']:None if r['rank_fraction'] is None else Fraction(r['rank_fraction']) for r in core.calculate(rows,list(vs))}
   return op.ranked('033_exact_ratio_rank',t,ratio,source_rank).get(p)
  self.c.Special.value=value
 def calculate(self,sid,ctx,*,baseline_trace=False):
  z=super().calculate(sid,ctx,baseline_trace=baseline_trace)
  if sid=='FORMULAIC101:033':
   for r in z['rows']:r['execution_version']='C47_REAL_NATIVE033_KEY_BOUNDARY_V1_1'
  return z

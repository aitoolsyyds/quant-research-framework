"""Extend frozen sidecar validation to the exact two declared ordinary overlays."""
from pathlib import Path
import ast,hashlib
SOURCE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_A76上半年真实结果独立验收_v69/compare_h1.py')
EXPECTED_SHA='4908db1db195af4e3c171a18e1404778800af219108100d9a2b5b810aaaab7c6'

def leaf_class(base):
 raw=SOURCE.read_bytes();assert hashlib.sha256(raw).hexdigest()==EXPECTED_SHA
 tree=ast.parse(raw);cls=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='LeafClock');fn=next(n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name=='add');text=ast.get_source_segment(raw.decode(),fn)
 changes={
  'ns==1':'ns==(2 if n in {641563,641950} else 1)',
  'g=bisect_right(self.carrier,c)-1':"carrier=[r[0] for r in self.geo['carrier_ranges'][str(ns)]];g=bisect_right(carrier,c)-1",
  "c-self.carrier[g]<self.geo['carrier_ranges']['1'][g][1]":"0<=c-carrier[g]<self.geo['carrier_ranges'][str(ns)][g][1]",
  'self.coords[ns,c]=(g,c-self.carrier[g],':'self.coords[ns,c]=(g,c-carrier[g],',
 }
 for old,new in changes.items():assert text.count(old)==1,old;text=text.replace(old,new)
 namespace=base.LeafClock.add.__globals__.copy();exec(compile(text,str(SOURCE)+':exact_two_namespace_sidecar_guard','exec'),namespace)
 return type('ExactMixedLeafClock',(base.LeafClock,),dict(add=namespace['add']))

def install(loaded):
 kernel=loaded[4][2];original=kernel.engine_for
 def engine_for(context):
  base,validator=original(context);boot=validator.load_b72
  def load():
   comparator,axis,transferred=boot();bootstrap=comparator.bootstrap
   def modules(reader):
    result=bootstrap(reader);result[1].LeafClock=leaf_class(result[1]);return result
   comparator.bootstrap=modules
   return comparator,axis,transferred
  validator.load_b72=load
  return base,validator
 kernel.engine_for=engine_for

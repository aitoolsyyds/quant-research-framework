"""Reuse frozen v3 native expression builder with field leaves and exact extra ops.
Only the318 source-registered formulas call this; no Provider/DAG/storage.
"""
from pathlib import Path
import sys,importlib.util,ast,re,hashlib,math
from fractions import Fraction
import pandas as pd,numpy as np
import qlib.data.ops as ops
from qlib.data.cache import H as CACHE
H=Path(__file__).resolve().parent;P=H.parent
s=importlib.util.spec_from_file_location('reused_frozen_C3_math',P/'C_共享时序算子扩展_v3/kernels.py');base=importlib.util.module_from_spec(s);s.loader.exec_module(base)
sp=importlib.util.spec_from_file_location('reused_frozen_C7_pearson',P/'C_横截面时序组合计算_v2/operators.py');stable=importlib.util.module_from_spec(sp);sp.loader.exec_module(stable)
_original_build=base.build
class FieldLeaf(base.CloseLeaf):
 def __init__(self,field,values):super().__init__(values);self.field=field
 def __str__(self):return 'BoundField_'+self.field+'_'+self.key

def build(node,leaves):
 if isinstance(node,ast.Name):
  if node.id not in leaves:raise ValueError('UNBOUND_FIELD')
  return leaves[node.id]
 return _original_build(node,leaves)
base.build=build
base.CALLS.update({name:getattr(ops,name)for name in ['Corr','Log','Max','Min','Less','IdxMax','IdxMin']})
class StableCorr(ops.Corr):
 def _load_internal(self,instrument,start_index,end_index,*args):
  left=self.feature_left.load(instrument,start_index,end_index,*args);right=self.feature_right.load(instrument,start_index,end_index,*args);ls=left.rolling(self.N,min_periods=1).std();rs=right.rolling(self.N,min_periods=1).std();mask=np.isclose(ls,0,atol=2e-5)|np.isclose(rs,0,atol=2e-5);out=[]
  for i in range(len(left)):
   if mask.iloc[i]if hasattr(mask,'iloc')else mask[i]:out.append(float('nan'));continue
   pairs=[(float(x),float(y))for x,y in zip(left.iloc[max(0,i-self.N+1):i+1],right.iloc[max(0,i-self.N+1):i+1])if math.isfinite(x)and math.isfinite(y)]
   if len(pairs)<2:out.append(float('nan'));continue
   value=stable.pearson([Fraction.from_float(x)for x,y in pairs],[Fraction.from_float(y)for x,y in pairs]);out.append(float('nan')if value is None else value)
  return pd.Series(out,index=left.index)

def evaluate(formula,inputs,*,stable_corr=False):
 leaves={f.upper():FieldLeaf(f,values)for f,values in inputs.items()}
 base.CALLS['Corr']=StableCorr if stable_corr else ops.Corr
 tree=ast.parse(re.sub(r'\$([a-z]+)',lambda m:m[1].upper(),formula),mode='eval');expr=base.build(tree,leaves)
 if len(CACHE['f']):raise ValueError('ISOLATED_EMPTY_CACHE_REQUIRED')
 try:
  key=hashlib.sha256(''.join(f+v.key for f,v in sorted(leaves.items())).encode()).hexdigest()
  with np.errstate(all='ignore'):out=expr.load('Q26_'+key,0,len(next(iter(inputs.values())))-1).tolist()
  left,right=expr.get_extended_window_size();assert right==0
 finally:CACHE['f'].clear()
 return [float(x)if math.isfinite(x)else None for x in out],left

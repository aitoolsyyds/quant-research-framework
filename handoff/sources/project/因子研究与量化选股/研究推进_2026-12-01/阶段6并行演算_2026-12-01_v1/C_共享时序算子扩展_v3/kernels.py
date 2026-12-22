"""Source-bound Qlib expression construction + five explicit Formulaic temporal cases.
No eval, Provider, cross-section rank or new general DAG.
"""
import ast,operator,hashlib,json,math
from pathlib import Path
import numpy as np,pandas as pd
import qlib.data.ops as ops
from qlib.data.cache import H as CACHE
from qlib.data.base import Expression
CALLS={n:getattr(ops,n)for n in ['Ref','Mean','Std','Rank','Slope','Rsquare','Resi','Quantile','Sum','Greater','Abs']}
BINARY={ast.Add:ops.Add,ast.Sub:ops.Sub,ast.Mult:ops.Mul,ast.Div:ops.Div}
COMPARE={ast.Gt:ops.Gt,ast.Lt:ops.Lt}
class CloseLeaf(ops.ExpressionOps):
 def __init__(self,values):self.values=pd.Series(values,dtype=float);self.key=hashlib.sha256(self.values.to_numpy().tobytes()).hexdigest()
 def __str__(self):return 'BoundClose_'+self.key
 def load(self,instrument,start,end,*args):return self.values.iloc[start:end+1].copy()
 def _load_internal(self,instrument,start,end,*args):return self.load(instrument,start,end,*args)
 def get_extended_window_size(self):return(0,0)
 def get_longest_back_rolling(self):return 0

def build(node,leaf):
 if isinstance(node,ast.Expression):return build(node.body,leaf)
 if isinstance(node,ast.Name)and node.id=='C':return leaf
 if isinstance(node,ast.Constant)and type(node.value)in(int,float):return node.value
 if isinstance(node,ast.BinOp)and type(node.op)in BINARY:return BINARY[type(node.op)](build(node.left,leaf),build(node.right,leaf))
 if isinstance(node,ast.Compare)and len(node.ops)==1 and type(node.ops[0])in COMPARE:return COMPARE[type(node.ops[0])](build(node.left,leaf),build(node.comparators[0],leaf))
 if isinstance(node,ast.Call)and isinstance(node.func,ast.Name)and node.func.id in CALLS and not node.keywords:return CALLS[node.func.id](*[build(a,leaf)for a in node.args])
 raise ValueError('UNBOUND_SOURCE_SYNTAX')

def qlib_series(variant,values):
 leaf=CloseLeaf(values);tree=ast.parse(variant['formula'].replace('$close','C'),mode='eval');expr=build(tree,leaf)
 if len(CACHE['f']):raise ValueError('DEDICATED_EMPTY_QLIB_CACHE_REQUIRED')
 try:
  with np.errstate(all='ignore'):out=expr.load('COMPONENT_'+leaf.key,0,len(values)-1).tolist()
 finally:
  CACHE['f'].clear()
 return [float(v)if math.isfinite(v)else None for v in out]

def formulaic_series(sid,values):
 c=pd.Series(values,dtype=float);d=c.diff()
 # PROJECT strict complete integer session windows; source math constants unchanged.
 if sid=='FORMULAIC101:009':
  lo=d.rolling(5,min_periods=5).min();hi=d.rolling(5,min_periods=5).max();x=d.where((lo>0)|(hi<0),-d);x[lo.isna()|hi.isna()]=np.nan
 elif sid=='FORMULAIC101:024':
  mean=c.rolling(100,min_periods=100).sum()/100;condition=(mean-mean.shift(100))/c.shift(100);lo=c.rolling(100,min_periods=100).min();x=(-(c-lo)).where(condition<=.05,-c.diff(3));x[condition.isna()]=np.nan
 elif sid in ('FORMULAIC101:046','FORMULAIC101:049','FORMULAIC101:051'):
  slope_change=(c.shift(20)-c.shift(10))/10-(c.shift(10)-c)/10
  if sid=='FORMULAIC101:046':x=pd.Series(np.where(slope_change>.25,-1,np.where(slope_change<0,1,-d)),index=c.index)
  else:
   cutoff=-.1 if sid.endswith('049')else-.05;x=pd.Series(np.where(slope_change<cutoff,1,-d),index=c.index)
  x[slope_change.isna()]=np.nan
 else:raise ValueError('NOT_BOUND_FORMULAIC')
 return [float(v)if math.isfinite(v)else None for v in x]

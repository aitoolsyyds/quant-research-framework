"""Independent bounded interpreter of ONLY the five pinned paper ASTs.
No production imports; independent Decimal100 correlations/SD and bisection ranks.
"""
from fractions import Fraction
from decimal import Decimal,localcontext
from bisect import bisect_left,bisect_right
import json

def D(x):
 if isinstance(x,Decimal):return x
 if isinstance(x,Fraction):return Decimal(x.numerator)/Decimal(x.denominator)
 return Decimal(x)
class SourceASTOracle:
 def __init__(self,data,pools,units):self.data=data;self.pools=pools;self.units=units;self.ranks={};self.memo={};self.node_stats=[];self.ids={}
 def identifier(self,node):
  k=id(node)
  if k not in self.ids:self.ids[k]=json.dumps(node,sort_keys=True,separators=(',',':'))
  return self.ids[k]
 def get(self,p,t,f):
  if t<0 or not self.units.get((p,t),False):return None
  raw=self.data.get((p,t))
  if raw is None:return None
  col={'open':0,'high':1,'low':2,'close':3,'volume':4}[f];v=raw[col];return None if v is None else Fraction.from_float(float(v))
 def rank(self,arg,t):
  key=self.identifier(arg),t
  if key not in self.ranks:
   values={p:self.ev(arg,p,t)for p in self.pools[t]};sorted_valid=sorted(x for x in values.values()if x is not None);N=len(sorted_valid);out={}
   for p,q in values.items():out[p]=None if q is None else Fraction(bisect_left(sorted_valid,q)+bisect_right(sorted_valid,q)+1,2*N)
   self.ranks[key]=out;self.node_stats.append({'argument_AST':key[0],'date_index':t,'full_denominator':len(values),'valid_denominator':N})
  return self.ranks[key]
 def ev(self,node,p,t):
  if t<0:return None
  kind=node['kind'];key=(id(node),p,t)
  if key in self.memo:return self.memo[key]
  if kind=='input':value=self.get(p,t,node['name'])
  elif kind=='number':value=Fraction(node['literal'])
  elif kind=='unary':
   x=self.ev(node['x'],p,t);value=None if x is None else-x
  elif kind=='binary':
   a=self.ev(node['left'],p,t);b=self.ev(node['right'],p,t);value=None
   if a is not None and b is not None:
    op=node['op']
    if isinstance(a,Decimal)or isinstance(b,Decimal):a,b=D(a),D(b)
    if op=='+':value=a+b
    elif op=='-':value=a-b
    elif op=='*':value=a*b
    elif op=='/':value=None if b==0 else a/b
    elif op=='<':value=a<b
    elif op=='^':
     assert b.denominator==1;value=a**int(b)
    else:raise ValueError('ORACLE_UNSUPPORTED_BINARY '+op)
  elif kind=='conditional':
   cond=self.ev(node['condition'],p,t);value=None if cond is None else self.ev(node['yes']if cond else node['no'],p,t)
  elif kind=='call':
   name=node['name'];args=node['args']
   if name=='rank':value=self.rank(args[0],t).get(p)
   else:
    w=int(Fraction(args[-1]['literal']))
    if name=='delay':value=self.ev(args[0],p,t-w)
    elif name=='delta':
     a=self.ev(args[0],p,t);b=self.ev(args[0],p,t-w);value=None if a is None or b is None else a-b
    else:
     xs=[self.ev(args[0],p,k)for k in range(t-w+1,t+1)];value=None
     if all(x is not None for x in xs):
      if name=='sum':value=sum(xs)
      elif name=='ts_min':value=min(xs)
      elif name=='ts_max':value=max(xs)
      elif name=='ts_rank':
       z=sorted(xs);q=xs[-1];value=Fraction(bisect_left(z,q)+bisect_right(z,q)+1,2*len(z))
      elif name=='stddev':
       mean=sum(xs)/len(xs);var=sum((x-mean)**2 for x in xs)/(len(xs)-1);value=D(var).sqrt()
      elif name in ['correlation','covariance']:
       ys=[self.ev(args[1],p,k)for k in range(t-w+1,t+1)]
       if all(y is not None for y in ys):
        mx=sum(xs)/len(xs);my=sum(ys)/len(ys);xy=sum((x-mx)*(y-my)for x,y in zip(xs,ys))
        if name=='covariance':value=xy/(len(xs)-1)
        else:
         xx=sum((x-mx)**2 for x in xs);yy=sum((y-my)**2 for y in ys)
         if xx!=0 and yy!=0:value=D(xy)/(D(xx)*D(yy)).sqrt()
      else:raise ValueError('ORACLE_UNSUPPORTED_CALL '+name)
  else:raise ValueError('ORACLE_KIND '+kind)
  self.memo[key]=value;return value
 def compute(self,specs,endpoint):
  results={}
  with localcontext()as ctx:
   ctx.prec=100
   for spec in specs:
    sid=spec['source_id'].split(':')[-1];tree=spec['exact_formula']['expression_tree'];self.memo={};results[sid]={p:self.ev(tree,p,endpoint)for p in self.pools[endpoint]}
  return results

"""Independent bounded interpreter of ONLY the eight pinned paper ASTs.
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
 def __init__(self,matrices,pids,pools):self.mats=matrices;self.index={p:i for i,p in enumerate(pids)};self.pools=pools;self.ranks={};self.memo={};self.node_stats=[];self.ids={};self.scales={}
 def identifier(self,node):
  k=id(node)
  if k not in self.ids:self.ids[k]=json.dumps(node,sort_keys=True,separators=(',',':'))
  return self.ids[k]
 def get(self,p,t,f):
  import math
  if t<0 or t>=self.mats['close'].shape[1]:return None
  if f=='returns':
   if t==0:return None
   a=self.get(p,t,'close');b=self.get(p,t-1,'close');return None if a is None or b is None or a<=0 or b<=0 else(a-b)/b
  v=float(self.mats[f][self.index[p],t]);return Fraction.from_float(v)if math.isfinite(v)and(v>=0 if f=='volume'else v>0)else None
 def rank(self,arg,t):
  key=self.identifier(arg),t
  if key not in self.ranks:
   values={}
   for p in self.pools[t]:
    values[p]=self.rank_key(arg,p,t);self.memo.clear()
   sorted_valid=sorted(x for x in values.values()if x is not None);N=len(sorted_valid);out={}
   for p,q in values.items():out[p]=None if q is None else Fraction(bisect_left(sorted_valid,q)+bisect_right(sorted_valid,q)+1,2*N)
   self.ranks[key]=out;self.node_stats.append({'argument_AST':key[0],'date_index':t,'full_denominator':len(values),'valid_denominator':N})
  return self.ranks[key]
 def exact_variance(self,node,p,t):
  arg,w=node['args'];n=int(Fraction(w['literal']));xs=[self.ev(arg,p,k)for k in range(t-n+1,t+1)]
  if any(x is None for x in xs):return None
  return (n*sum(x*x for x in xs)-sum(xs)**2)/(n*(n-1))
 def powered(self,node,p,t):
  base,exponent=node['args'];assert Fraction(exponent['literal'])==2
  if base['kind']=='conditional':
   cond=self.ev(base['condition'],p,t)
   if cond is None:return None
   base=base['yes']if cond else base['no']
  if base['kind']=='call'and base['name']=='stddev':return self.exact_variance(base,p,t)
  q=self.ev(base,p,t);return None if q is None else(1 if q>=0 else -1)*q*q
 def rank_key(self,node,p,t):
  if node['kind']=='binary'and node['op']=='/'and all(node[k]['kind']=='call'and node[k]['name']=='stddev'for k in ['left','right']):
   a=self.exact_variance(node['left'],p,t);b=self.exact_variance(node['right'],p,t);return None if a is None or b is None or b==0 else a/b
  if node['kind']=='call'and node['name']=='correlation':
   a,b,w=node['args'];n=int(w['literal']);xs=[self.ev(a,p,k)for k in range(t-n+1,t+1)];ys=[self.ev(b,p,k)for k in range(t-n+1,t+1)]
   if any(x is None for x in xs+ys):return None
   # Independent raw-sum exact moment identity (Fraction prevents cancellation).
   sx=sum(xs);sy=sum(ys);xy=n*sum(x*y for x,y in zip(xs,ys))-sx*sy;xx=n*sum(x*x for x in xs)-sx*sx;yy=n*sum(y*y for y in ys)-sy*sy
   return None if xx==0 or yy==0 else(1 if xy>0 else -1 if xy<0 else 0)*xy*xy/(xx*yy)
  if node['kind']=='call'and node['name']=='delta'and node['args'][0]['kind']=='call'and node['args'][0]['name']=='log':
   a=self.ev(node['args'][0]['args'][0],p,t);b=self.ev(node['args'][0]['args'][0],p,t-int(node['args'][1]['literal']));return None if a is None or b is None or a<=0 or b<=0 else a/b
  if node['kind']=='call'and node['name']=='stddev':
   a,w=node['args'];n=int(w['literal']);xs=[self.ev(a,p,k)for k in range(t-n+1,t+1)]
   if any(x is None for x in xs):return None
   return (n*sum(x*x for x in xs)-sum(xs)**2)/(n*(n-1))
  return self.ev(node,p,t)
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
    else:raise ValueError('ORACLE_UNSUPPORTED_BINARY '+op)
  elif kind=='conditional':
   cond=self.ev(node['condition'],p,t);value=None if cond is None else self.ev(node['yes']if cond else node['no'],p,t)
  elif kind=='call':
   name=node['name'];args=node['args']
   if name=='rank':value=self.rank(args[0],t).get(p)
   elif name=='signedpower':value=self.powered(node,p,t)
   elif name=='scale':
    keyscale=(self.identifier(args[0]),t)
    if keyscale not in self.scales:
     vals={q:self.ev(args[0],q,t)for q in self.pools[t]};denom=sum(abs(x)for x in vals.values()if x is not None);self.scales[keyscale]={q:None if x is None or denom==0 else x/denom for q,x in vals.items()}
    value=self.scales[keyscale].get(p)
   elif name in ['sign','log']:
    q=self.ev(args[0],p,t);value=None if q is None else Fraction((q>0)-(q<0))if name=='sign'else None if q<=0 else D(q).ln()
   else:
    w=int(Fraction(args[-1]['literal']))
    if name=='delay':value=self.ev(args[0],p,t-w)
    elif name=='delta':
     a=self.ev(args[0],p,t);b=self.ev(args[0],p,t-w);value=None if a is None or b is None else a-b
    else:
     xs=[self.ev(args[0],p,k)for k in range(t-w+1,t+1)];value=None
     if all(x is not None for x in xs):
      if name=='sum':value=sum(xs)
      elif name=='ts_argmax':value=Fraction(xs.index(max(xs))+1)
      elif name in ['ts_min','min']:value=min(xs)
      elif name=='product':
       value=Fraction(1)
       for x in xs:value*=x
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
   ctx.prec=160
   for spec in specs:
    sid=spec['source_id'].split(':')[-1];tree=spec['exact_formula']['expression_tree'];self.memo={};results[sid]={}
    for p in self.pools[endpoint]:
     results[sid][p]=self.ev(tree,p,endpoint);self.memo.clear()
  return results

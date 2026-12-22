"""Seven explicit PROJECT Formulaic cases; reused exact CS ordinal-rank algorithm.
No registry fallback, no generic production DAG. Full-window != Qlib min1.
"""
from fractions import Fraction
import math
FIELDS={'open':0,'high':1,'low':2,'close':3,'volume':4}
IDS=('003','010','013','020','038','040','044')
def rank(values,pool):
 valid=sorted((values.get(pid),pid)for pid in pool if values.get(pid)is not None);n=len(valid);result={pid:None for pid in pool};i=0
 while i<n:
  j=i+1
  while j<n and valid[j][0]==valid[i][0]:j+=1
  q=Fraction(i+j+1,2*n)
  for k in range(i,j):result[valid[k][1]]=q
  i=j
 return result

def covariance(xs,ys):
 if len(xs)!=len(ys)or len(xs)<2 or any(x is None for x in xs+ys):return None
 n=len(xs);mx=sum(xs)/n;my=sum(ys)/n;return sum((x-mx)*(y-my)for x,y in zip(xs,ys))/(n-1)
def variance(xs):return covariance(xs,xs)
def pearson(xs,ys):
 if any(x is None for x in xs+ys)or len(xs)!=len(ys)or len(xs)<2:return None
 # Source-rule zero only; no arbitrary nearzero cutoff. Center+scale copied conceptually
 # from the separately accepted stableOLS project version, not unstable second moments.
 xx=[float(x)for x in xs];yy=[float(y)for y in ys];dx=[x-xx[0]for x in xx];dy=[y-yy[0]for y in yy];sx=max(abs(x)for x in dx);sy=max(abs(y)for y in dy)
 if sx==0 or sy==0:return None
 dx=[x/sx for x in dx];dy=[y/sy for y in dy];mx=math.fsum(dx)/len(dx);my=math.fsum(dy)/len(dy);dx=[x-mx for x in dx];dy=[y-my for y in dy];a=math.fsum(x*x for x in dx);b=math.fsum(y*y for y in dy)
 if a==0 or b==0:return None
 return math.fsum(x*y for x,y in zip(dx,dy))/math.sqrt(a*b)

class Production:
 def __init__(self,data,pools,units):self.data=data;self.pools=pools;self.units=units;self.ranks={};self.node_stats=[];self.prices={}
 def get(self,pid,di,field):
  if di<0:return None
  key=(pid,di,field)
  if key in self.prices:return self.prices[key]
  r=self.data.get((pid,di));v=None if r is None or not self.units.get((pid,di),False)else r[FIELDS[field]];out=None if v is None else Fraction.from_float(float(v));self.prices[key]=out;return out
 def window(self,pid,di,field,n):return[self.get(pid,k,field)for k in range(di-n+1,di+1)]
 def node_rank(self,label,di,fn):
  key=(label,di)
  if key not in self.ranks:
   pool=self.pools[di];values={p:fn(p)for p in pool};self.ranks[key]=rank(values,pool);self.node_stats.append({'node':label,'date_index':di,'full_denominator':len(pool),'valid_denominator':sum(x is not None for x in values.values())})
  return self.ranks[key]
 def field_rank(self,f,di):return self.node_rank('R('+f+')',di,lambda p:self.get(p,di,f))
 def changed_010(self,p,di):
  xs=self.window(p,di,'close',5)
  if any(x is None for x in xs):return None
  changes=[b-a for a,b in zip(xs,xs[1:])];d=changes[-1];return d if min(changes)>0 or max(changes)<0 else-d
 def cov013(self,p,di):
  xs=[self.field_rank('close',k).get(p)for k in range(di-4,di+1)];ys=[self.field_rank('volume',k).get(p)for k in range(di-4,di+1)];return covariance(xs,ys)
 def t_rank(self,p,di):
  xs=self.window(p,di,'close',10)
  if any(x is None for x in xs):return None
  last=xs[-1];return Fraction(2*sum(x<last for x in xs)+sum(x==last for x in xs)+1,20)
 def ratio_co(self,p,di):
  c=self.get(p,di,'close');o=self.get(p,di,'open');return None if c is None or o is None else c/o
 def delta_open(self,p,di,field):
  o=self.get(p,di,'open');lag=self.get(p,di-1,field);return None if o is None or lag is None else o-lag
 def value(self,sid,p,di):
  if sid=='003':
   q=pearson([self.field_rank('open',k).get(p)for k in range(di-9,di+1)],[self.field_rank('volume',k).get(p)for k in range(di-9,di+1)]);return None if q is None else-q
  if sid=='010':return self.node_rank('R(conditional_deltaC4)',di,lambda p:self.changed_010(p,di)).get(p)
  if sid=='013':
   q=self.node_rank('R(Cov(R(C),R(V),5))',di,lambda p:self.cov013(p,di)).get(p);return None if q is None else-q
  if sid=='020':
   qs=[self.node_rank('R(O-Lag('+f+',1))',di,lambda p,f=f:self.delta_open(p,di,f)).get(p)for f in ['high','close','low']];return None if any(q is None for q in qs)else-qs[0]*qs[1]*qs[2]
  if sid=='038':
   a=self.node_rank('R(T_rank(C,10))',di,lambda p:self.t_rank(p,di)).get(p);b=self.node_rank('R(C/O)',di,lambda p:self.ratio_co(p,di)).get(p);return None if a is None or b is None else-a*b
  if sid=='040':
   a=self.node_rank('R(SD(H,10))_exact_variance_order',di,lambda p:variance(self.window(p,di,'high',10))).get(p);b=pearson(self.window(p,di,'high',10),self.window(p,di,'volume',10));return None if a is None or b is None else-float(a)*b
  if sid=='044':
   q=pearson(self.window(p,di,'high',5),[self.field_rank('volume',k).get(p)for k in range(di-4,di+1)]);return None if q is None else-q
  raise ValueError('EXACT7_ONLY')
 def compute(self,endpoint):return{sid:{p:self.value(sid,p,endpoint)for p in self.pools[endpoint]}for sid in IDS}

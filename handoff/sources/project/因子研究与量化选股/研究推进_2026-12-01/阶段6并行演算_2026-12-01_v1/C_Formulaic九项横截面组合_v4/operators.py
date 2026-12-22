from pathlib import Path
from fractions import Fraction
import importlib.util,sys
p=Path(__file__).resolve().parent.parent/'C_横截面时序组合计算_v2/operators.py'
s=importlib.util.spec_from_file_location('accepted_c7_math',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
IDS=('002','004','015','016','022','030','045','055','060')
def complete(xs):return all(x is not None for x in xs)
def time_rank(xs):
 if not complete(xs):return None
 q=xs[-1];return Fraction(2*sum(x<q for x in xs)+sum(x==q for x in xs)+1,2*len(xs))
def corr_order(xs,ys):
 a=m.variance(xs);b=m.variance(ys);c=m.covariance(xs,ys)
 if a is None or b is None or a==0 or b==0:return None
 return (1 if c>0 else -1 if c<0 else 0)*c*c/(a*b)
class Production(m.Production):
 def r(self,label,t,fn):return self.node_rank(label,t,fn)
 def seq(self,p,t,n,fn):return [fn(p,k)for k in range(t-n+1,t+1)]
 def summ(self,p,t,n,f,lag=0):
  xs=self.window(p,t-lag,f,n);return sum(xs)if complete(xs)else None
 def ratio002(self,p,t):
  a=self.get(p,t,'volume');b=self.get(p,t-2,'volume');return None if a is None or b is None or a<=0 or b<=0 else a/b
 def co(self,p,t):
  c=self.get(p,t,'close');o=self.get(p,t,'open');return None if c is None or o is None or o==0 else(c-o)/o
 def corr015(self,p,t):
  xs=[self.field_rank('high',k).get(p)for k in range(t-2,t+1)];ys=[self.field_rank('volume',k).get(p)for k in range(t-2,t+1)];return corr_order(xs,ys)
 def cov016(self,p,t):return m.covariance([self.field_rank('high',k).get(p)for k in range(t-4,t+1)],[self.field_rank('volume',k).get(p)for k in range(t-4,t+1)])
 def signsum(self,p,t):
  xs=self.window(p,t,'close',4)
  if not complete(xs):return None
  return sum(1 if b>a else -1 if b<a else 0 for a,b in zip(xs,xs[1:]))
 def corr045(self,p,t):return corr_order(self.seq(p,t,2,lambda p,k:self.summ(p,k,5,'close')),self.seq(p,t,2,lambda p,k:self.summ(p,k,20,'close')))
 def ratio055(self,p,t):
  c=self.get(p,t,'close');ls=self.window(p,t,'low',12);hs=self.window(p,t,'high',12)
  if c is None or not complete(ls+hs):return None
  low=min(ls);high=max(hs);return None if high==low else(c-low)/(high-low)
 def imbalanceV(self,p,t):
  c,h,l,v=[self.get(p,t,f)for f in ['close','high','low','volume']]
  return None if not complete([c,h,l,v])or h==l else((c-l)-(h-c))/(h-l)*v
 def argmax(self,p,t):
  xs=self.window(p,t,'close',10);return None if not complete(xs)else Fraction(xs.index(max(xs))+1)
 def scale_rank(self,label,t,fn):
  key=(label+'_L1',t)
  if key not in self.ranks:
   vals=self.r(label,t,fn);denom=sum(abs(x)for x in vals.values()if x is not None);self.ranks[key]={p:None if x is None or denom==0 else x/denom for p,x in vals.items()};self.node_stats.append({'node':label+'_L1','date_index':t,'full_denominator':len(vals),'valid_denominator':sum(x is not None for x in vals.values()),'L1_exact_denominator':str(denom)})
  return self.ranks[key]
 def value(self,sid,p,t):
  if sid=='002':
   a=[self.r('R(logV_delta2)_exact_ratio',k,lambda p,k=k:self.ratio002(p,k)).get(p)for k in range(t-5,t+1)];b=[self.r('R((C-O)/O)',k,lambda p,k=k:self.co(p,k)).get(p)for k in range(t-5,t+1)];v=m.pearson(a,b);return None if v is None else-v
  if sid=='004':
   q=time_rank([self.field_rank('low',k).get(p)for k in range(t-8,t+1)]);return None if q is None else-q
  if sid=='015':
   xs=[self.r('R(Corr(R(H),R(V),3))_exact_rho2',k,lambda p,k=k:self.corr015(p,k)).get(p)for k in range(t-2,t+1)];return None if not complete(xs)else-sum(xs)
  if sid=='016':
   q=self.r('R(Cov(R(H),R(V),5))',t,lambda p:self.cov016(p,t)).get(p);return None if q is None else-q
  if sid=='022':
   a=m.pearson(self.window(p,t,'high',5),self.window(p,t,'volume',5));b=m.pearson(self.window(p,t-5,'high',5),self.window(p,t-5,'volume',5));q=self.r('R(SD(C,20))_exact_variance',t,lambda p:m.variance(self.window(p,t,'close',20))).get(p);return None if not complete([a,b,q])else-(a-b)*float(q)
  if sid=='030':
   q=self.r('R(signsum3)',t,lambda p:self.signsum(p,t)).get(p);a=self.summ(p,t,5,'volume');b=self.summ(p,t,20,'volume');return None if not complete([q,a,b])or b==0 else(1-q)*a/b
  if sid=='045':
   a=self.r('R(mean(delayC5,20))',t,lambda p:None if self.summ(p,t,20,'close',5)is None else self.summ(p,t,20,'close',5)/20).get(p);b=m.pearson(self.window(p,t,'close',2),self.window(p,t,'volume',2));c=self.r('R(Corr(S(C,5),S(C,20),2))_exact_rho2',t,lambda p:self.corr045(p,t)).get(p);return None if not complete([a,b,c])else-float(a)*b*float(c)
  if sid=='055':
   a=[self.r('R(stochastic12)',k,lambda p,k=k:self.ratio055(p,k)).get(p)for k in range(t-5,t+1)];b=[self.field_rank('volume',k).get(p)for k in range(t-5,t+1)];q=m.pearson(a,b);return None if q is None else-q
  if sid=='060':
   a=self.scale_rank('R(imbalanceV)',t,lambda p:self.imbalanceV(p,t)).get(p);b=self.scale_rank('R(argmaxC10_oldest1)',t,lambda p:self.argmax(p,t)).get(p);return None if not complete([a,b])else-(2*a-b)
  raise ValueError('EXACT9_ONLY')
 def compute(self,endpoint):return{sid:{p:self.value(sid,p,endpoint)for p in self.pools[endpoint]}for sid in IDS}

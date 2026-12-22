from pathlib import Path
from fractions import Fraction as F
import math,importlib.util,sys
p=Path(__file__).resolve().parent.parent/'C_横截面时序组合计算_v2/operators.py';s=importlib.util.spec_from_file_location('frozen_price_ops',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
IDS=('001','008','014','019','029','034','035','052')
def finite(xs):return all(x is not None for x in xs)
def time_rank(xs):
 if not finite(xs):return None
 q=xs[-1];return F(2*sum(x<q for x in xs)+sum(x==q for x in xs)+1,2*len(xs))
class Production:
 def __init__(self,matrices,pids,pools):self.mats=matrices;self.index={p:i for i,p in enumerate(pids)};self.pools=pools;self.ranks={};self.node_stats=[];self.sums={}
 def get(self,p,t,field):
  if t<0 or t>=self.mats['close'].shape[1]:return None
  if field=='returns':
   if t<1:return None
   a=self.get(p,t,'close');b=self.get(p,t-1,'close');return None if a is None or b is None or a<=0 or b<=0 else a/b-1
  v=float(self.mats[field][self.index[p],t]);return F.from_float(v)if math.isfinite(v)and(v>=0 if field=='volume'else v>0)else None
 def win(self,p,t,n,field):return[self.get(p,k,field)for k in range(t-n+1,t+1)]
 def r(self,label,t,fn):
  key=label,t
  if key not in self.ranks:
   pool=self.pools[t];values={p:fn(p)for p in pool};self.ranks[key]=m.rank(values,pool);self.node_stats.append({'node':label,'date_index':t,'full_denominator':len(pool),'valid_denominator':sum(x is not None for x in values.values())})
  return self.ranks[key]
 def summ(self,p,t,n,field):
  key=p,t,n,field
  if key not in self.sums:
   xs=self.win(p,t,n,field);self.sums[key]=sum(xs)if finite(xs)else None
  return self.sums[key]
 def delta(self,p,t,n,field):
  a=self.get(p,t,field);b=self.get(p,t-n,field);return None if a is None or b is None else a-b
 def powered001(self,p,t):
  r=self.get(p,t,'returns')
  if r is None:return None
  if r<0:return m.variance(self.win(p,t,20,'returns'))
  c=self.get(p,t,'close');return None if c is None else c*c
 def arg001(self,p,t):
  xs=[self.powered001(p,k)for k in range(t-4,t+1)];return None if not finite(xs)else F(xs.index(max(xs))+1)
 def product008(self,p,t):
  a=self.summ(p,t,5,'open');b=self.summ(p,t,5,'returns');return None if a is None or b is None else a*b
 def delta008(self,p,t):
  a=self.product008(p,t);b=self.product008(p,t-10);return None if a is None or b is None else a-b
 def sum019(self,p,t):
  q=self.summ(p,t,250,'returns');return None if q is None else 1+q
 def inner029(self,p,t):
  a=self.r('029_R_delta(Cminus1,5)',t,lambda p:self.delta(p,t,5,'close'))
  b=self.r('029_R_neg_Rdelta',t,lambda p:None if a.get(p)is None else-a[p]);return self.r('029_R_R_neg_Rdelta',t,lambda p:b.get(p)).get(p)
 def min029(self,p,t):
  a=self.inner029(p,t);b=self.inner029(p,t-1);return None if a is None or b is None else min(a,b)
 def outer029(self,p,t):
  key='029_log_L1_rank_identity',t
  if key not in self.ranks:
   values={p:self.min029(p,t)for p in self.pools[t]};assert all(v is None or 0<v<=1 for v in values.values());defined=any(v is not None and v!=1 for v in values.values())
   self.ranks[key]=m.rank(values,self.pools[t])if defined else{p:None for p in self.pools[t]};self.node_stats.append({'node':key[0],'date_index':t,'full_denominator':len(values),'valid_denominator':sum(v is not None for v in values.values())if defined else 0,'L1_log_nonzero_proven':defined,'identity':'rank(rank(scale(log(b))))=rank(b); sum1/product1 unchanged'})
  return self.ranks[key].get(p)
 def ratio034(self,p,t):
  a=m.variance(self.win(p,t,2,'returns'));b=m.variance(self.win(p,t,5,'returns'));return None if a is None or b is None or b==0 else a/b
 def sum034(self,p,t):
  a=self.r('034_R_SD2_over_SD5_exact_varratio',t,lambda p:self.ratio034(p,t)).get(p);b=self.r('034_R_deltaC1',t,lambda p:self.delta(p,t,1,'close')).get(p);return None if a is None or b is None else(1-a)+(1-b)
 def sum052(self,p,t):
  # Literal SUM(r,240)-SUM(r,20) cancellation performed in exact arithmetic.
  xs=[self.get(p,k,'returns')for k in range(t-239,t-19)];tail=self.win(p,t,20,'returns')
  return None if not finite(xs+tail)else sum(xs)/220
 def value(self,sid,p,t):
  if sid=='001':
   q=self.r('001_R_argmax5_powered_condition',t,lambda p:self.arg001(p,t)).get(p);return None if q is None else q-F(1,2)
  if sid=='008':
   q=self.r('008_R_delta_Osum5_Rsum5_10',t,lambda p:self.delta008(p,t)).get(p);return None if q is None else-q
  if sid=='014':
   q=self.r('014_R_delta_r3',t,lambda p:self.delta(p,t,3,'returns')).get(p);rho=m.pearson(self.win(p,t,10,'open'),self.win(p,t,10,'volume'));return None if q is None or rho is None else-float(q)*rho
  if sid=='019':
   q=self.r('019_R_1plusSum_r250',t,lambda p:self.sum019(p,t)).get(p);d=self.delta(p,t,7,'close');return None if q is None or d is None else-((d>0)-(d<0))*(1+q)
  if sid=='029':
   xs=[self.outer029(p,k)for k in range(t-4,t+1)];rs=[self.get(p,k,'returns')for k in range(t-10,t-5)];tr=time_rank([None if x is None else-x for x in rs]);return None if not finite(xs)or tr is None else min(xs)+tr
  if sid=='034':return self.r('034_outer_R',t,lambda p:self.sum034(p,t)).get(p)
  if sid=='035':
   a=time_rank(self.win(p,t,32,'volume'));bxs=[]
   for k in range(t-15,t+1):
    c,h,l=[self.get(p,k,f)for f in ['close','high','low']];bxs.append(None if not finite([c,h,l])else c+h-l)
   b=time_rank(bxs);c=time_rank(self.win(p,t,32,'returns'));return None if not finite([a,b,c])else a*(1-b)*(1-c)
  if sid=='052':
   a=self.win(p,t,5,'low');b=self.win(p,t-5,5,'low');q=self.r('052_R_mean_older220_r',t,lambda p:self.sum052(p,t)).get(p);v=time_rank(self.win(p,t,5,'volume'));return None if not finite(a+b)or q is None or v is None else(-min(a)+min(b))*q*v
  raise ValueError('EXACT8_ONLY')
 def compute(self,t):return{sid:{p:self.value(sid,p,t)for p in self.pools[t]}for sid in IDS}

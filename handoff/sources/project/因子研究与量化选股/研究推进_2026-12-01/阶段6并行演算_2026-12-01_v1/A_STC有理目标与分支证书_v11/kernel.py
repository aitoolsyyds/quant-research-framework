"""Ideal rational unity EMA target; exact first layer, outward rational enclosures.
No float or Decimal decisions. The interval layer never guesses a stochastic branch.
"""
from fractions import Fraction as F
from dataclasses import dataclass
import time
VERSION='PROJECT_STC_IDEAL_RATIONAL_UNITY_EMA_FIXEDSEED_V1'
@dataclass(frozen=True)
class Bound:
 lo:int
 hi:int
 bits:int=256
 def __post_init__(self):assert self.lo<=self.hi
 @property
 def S(self):return 1<<self.bits
 @classmethod
 def from_fraction(cls,x,bits=256):
  x=F(x);a=x.numerator*(1<<bits);b=x.denominator;return cls(a//b,-((-a)//b),bits)
 def __add__(self,o):
  assert self.bits==o.bits;return Bound(self.lo+o.lo,self.hi+o.hi,self.bits)
 def __sub__(self,o):
  assert self.bits==o.bits;return Bound(self.lo-o.hi,self.hi-o.lo,self.bits)
 def half(self):return Bound(self.lo//2,-((-self.hi)//2),self.bits)
 def ratio100(self,den):
  assert self.bits==den.bits and den.lo>0 and self.lo>=0
  a=self.lo*100*self.S;b=self.hi*100*self.S
  return Bound(a//den.hi,-((-b)//den.lo),self.bits)
 def fractions(self):return F(self.lo,self.S),F(self.hi,self.S)
 def record(self):return {'lo':str(self.lo),'hi':str(self.hi),'scale_power2':self.bits}
def macd_exact(values,fast=23,slow=50):
 fast,slow=sorted((fast,slow));x=list(map(F,values));assert len(x)>=slow
 a=sum(x[slow-fast:slow],F(0))/fast;b=sum(x[:slow],F(0))/slow;kf=F(2,fast+1);ks=F(2,slow+1);out=[a-b]
 for z in x[slow:]:a+=kf*(z-a);b+=ks*(z-b);out.append(a-b)
 return out
def exact_stage(v,cycle=10,deadline=None,progress=None):
 held=z=F(0);out=[]
 for t in range(cycle-1,len(v)):
  if deadline is not None and time.monotonic()>deadline:raise TimeoutError('exact Fraction budget exceeded; no result claimed')
  w=v[t-cycle+1:t+1];lo=min(w);hi=max(w)
  if hi>lo:held=100*(v[t]-lo)/(hi-lo)
  z=held if not out else(z+held)/2;out.append(z)
  if progress and len(out)%32==0:progress({'stage':'EXACT_PROGRESS','outputs':len(out),'denominator_bits':z.denominator.bit_length()})
 return out
def exact_baseline(values,fast=23,slow=50,cycle=10,seconds=10,progress=None):
 end=time.monotonic()+seconds;m=macd_exact(values,fast,slow);first=exact_stage(m,cycle,end,progress);return max(fast,slow)-1+2*(cycle-1),exact_stage(first,cycle,end,progress)
def certified(values,fast=23,slow=50,cycle=10,bits=256,progress=None):
 m=macd_exact(values,fast,slow);held=F(0);pf=[];first_branches=[];zero=Bound(0,0,bits)
 for t in range(cycle-1,len(m)):
  w=m[t-cycle+1:t+1];lo=min(w);hi=max(w)
  branch='POSITIVE_EXACT_RANGE'if hi>lo else'EXACT_ZERO_RANGE_HOLD'
  if hi>lo:held=100*(m[t]-lo)/(hi-lo)
  q=Bound.from_fraction(held,bits);z=q if not pf else(pf[-1]+q).half();pf.append(z);first_branches.append(branch)
 second=[];certs=[];held2=zero
 for t in range(cycle-1,len(pf)):
  w=pf[t-cycle+1:t+1];low=Bound(min(v.lo for v in w),min(v.hi for v in w),bits);high=Bound(max(v.lo for v in w),max(v.hi for v in w),bits);rng=high-low
  if rng.lo>0:
   numerator=pf[t]-low
   # Exact minimum guarantees numerator >=0 and <=range; intersect with proven domain.
   numerator=Bound(max(0,numerator.lo),max(0,numerator.hi),bits)
   held2=numerator.ratio100(rng);held2=Bound(max(0,held2.lo),min(100*(1<<bits),held2.hi),bits);branch='POSITIVE_RANGE_CERTIFIED'
  elif all(v.lo==v.hi==w[0].lo for v in w):branch='EXACT_ZERO_RANGE_HOLD'
  else:
   return {'lookback':max(fast,slow)-1+2*(cycle-1),'outputs':second,'certificates':certs,'first_branches':first_branches,'state':'RANGE_BRANCH_UNCERTIFIED','failed_output_ordinal':max(fast,slow)-1+(cycle-1)+t,'unresolved_range':rng.record(),'macd':m}
  z=held2 if not second else(second[-1]+held2).half();second.append(z);certs.append({'input_ordinal':max(fast,slow)-1+(cycle-1)+t,'branch':branch,'range':rng.record(),'held_fraction':held2.record(),'output':z.record()})
  if progress and len(second)%64==0:progress({'stage':'CERTIFIED_PROGRESS','outputs':len(second),'last_width_units':z.hi-z.lo})
 return {'lookback':max(fast,slow)-1+2*(cycle-1),'outputs':second,'certificates':certs,'first_branches':first_branches,'state':'CERTIFIED','macd':m}

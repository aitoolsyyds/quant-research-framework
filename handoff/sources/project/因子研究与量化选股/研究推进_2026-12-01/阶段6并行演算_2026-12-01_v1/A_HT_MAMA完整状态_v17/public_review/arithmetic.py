"""Certified real-root DFT projection on a supplied native state window.
Outward fixed-grid rational arithmetic. No Decimal-derived branch decisions.
"""
from fractions import Fraction as F
from math import factorial
from dataclasses import dataclass
from functools import lru_cache
BITS=512;S=1<<BITS
@dataclass(frozen=True)
class I:
 lo:int
 hi:int
 def __post_init__(self):assert self.lo<=self.hi
 @classmethod
 def point(cls,x):
  x=F(x);n=x.numerator*S;d=x.denominator;return cls(n//d,-((-n)//d))
 def __add__(self,o):return I(self.lo+o.lo,self.hi+o.hi)
 def __neg__(self):return I(-self.hi,-self.lo)
 def __sub__(self,o):return self+-o
 def __mul__(self,o):
  v=[a*b for a in [self.lo,self.hi]for b in [o.lo,o.hi]];return I(min(v)//S,-((-max(v))//S))
 def __truediv__(self,o):
  if o.lo<=0<=o.hi:raise ValueError('DENOMINATOR_SIGN_UNCERTIFIED')
  v=[F(a*S,b)for a in [self.lo,self.hi]for b in [o.lo,o.hi]];l=min(v);u=max(v);return I(l.numerator//l.denominator,-((-u.numerator)//u.denominator))
 def record(self):return {'lo':str(self.lo),'hi':str(self.hi),'scale_power2':BITS}
 def fractions(self):return F(self.lo,S),F(self.hi,S)

def arctan_alternating(x,n):
 term=x;total=F(0)
 for k in range(n):total+=(-1)**k*term/(2*k+1);term*=x*x
 nextterm=(-1)**n*term/(2*n+1);return min(total,total+nextterm),max(total,total+nextterm)
@lru_cache(maxsize=1)
def pi_interval():
 a,b=arctan_alternating(F(1,5),150);c,d=arctan_alternating(F(1,239),48);lo=16*a-4*d;hi=16*b-4*c;return I(I.point(lo).lo,I.point(hi).hi)
@lru_cache(maxsize=2048)
def trig_weight(j,n):
 # Reduce to [-pi,pi] by exact periodicity; Taylor remainder bound uses |x|<4.
 if j*2>n:j-=n
 x=pi_interval()*I.point(F(2*j,n));xx=x*x;sin_term=x;sin_sum=x;cos_term=I.point(1);cos_sum=cos_term
 for k in range(1,81):
  sin_term=-(sin_term*xx/I.point((2*k)*(2*k+1)));sin_sum=sin_sum+sin_term
  cos_term=-(cos_term*xx/I.point((2*k-1)*(2*k)));cos_sum=cos_sum+cos_term
 # After terms through degree161/160, absolute tails <=4^163/163!,4^162/162!.
 e_s=I.point(F(4)**163/factorial(163)).hi;e_c=I.point(F(4)**162/factorial(162)).hi
 return I(sin_sum.lo-e_s,sin_sum.hi+e_s),I(cos_sum.lo-e_c,cos_sum.hi+e_c)

@lru_cache(maxsize=4096)
def project(window,n):
 if len(window)!=n or not 2<=n<=50:raise ValueError('EXACT_COMPLETE_NATIVE_WINDOW_REQUIRED')
 # Sum Nth roots=0: remove a rational anchor exactly before numerical projection.
 anchor=F(window[0]);sin_sum=cos_sum=I.point(0)
 for j,v in enumerate(window):
  value=I.point(F(v)-anchor);si,co=trig_weight(j,n);sin_sum=sin_sum+value*si;cos_sum=cos_sum+value*co
 return {'sin_projection':sin_sum,'cos_projection':cos_sum,'center_anchor':str(anchor),'periodic_centering_identity':'sum of all Nth roots zero for N>=2; exact rational native input differences'}

def atan_point(x):
 x=F(x)
 if x<0:return -atan_point(-x)
 if x>1:return pi_interval()/I.point(2)-atan_point(1/x)
 if x>F(1,2):return pi_interval()/I.point(4)+atan_point((x-1)/(x+1))
 a=I.point(x);xx=a*a;term=a;total=a
 for k in range(1,321):term=-(term*xx);total=total+term/I.point(2*k+1)
 # Endpoint x<=1/2, alternating remainder after degree641.
 error=I.point(F(1,2)**643/643).hi;return I(total.lo-error,total.hi+error)
def atan_interval(x):
 lo,hi=x.fractions();l=atan_point(lo);u=atan_point(hi);return I(l.lo,u.hi)
@lru_cache(maxsize=4096)
def atan_ratio(sin_proj,cos_proj):
 ratio=sin_proj/cos_proj;return atan_interval(ratio)*I.point(180)/pi_interval()

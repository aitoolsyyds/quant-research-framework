"""Different construction: closed-form EMA weights and convolution half smoothers.
Short rational answers are exact; Decimal long reference is a crosscheck, not branch proof.
"""
from fractions import Fraction
from decimal import Decimal,localcontext
def reference(values,fast=23,slow=50,cycle=10,precision=None):
 T=Fraction if precision is None else Decimal
 def compute():
  x=[T(v)for v in values];f,s=sorted((fast,slow))
  def ema_at(n,t):
   start=s-n;seed=sum(x[start:s],T(0))/n;b=T(n-1)/T(n+1);a=T(2)/T(n+1);k=t-(s-1)
   return b**k*seed+sum((a*b**(t-j)*x[j]for j in range(s,t+1)),T(0))
  line=[ema_at(f,t)-ema_at(s,t)for t in range(s-1,len(x))]
  def stoch_smooth(v):
   held=T(0);raw=[]
   for t in range(cycle-1,len(v)):
    w=v[t-cycle+1:t+1];low=min(w);high=max(w)
    if high!=low:held=T(100)*(v[t]-low)/(high-low)
    raw.append(held)
   return [raw[0]/T(2)**t+sum((raw[j]/T(2)**(t-j+1)for j in range(1,t+1)),T(0))for t in range(len(raw))]
  return s-1+2*(cycle-1),stoch_smooth(stoch_smooth(line))
 if precision is None:return compute()
 with localcontext()as ctx:ctx.prec=precision;return compute()

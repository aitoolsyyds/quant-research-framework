"""Independent masks + Fraction raw moments + bisection ranks, no production imports."""
from fractions import Fraction as F
from bisect import bisect_left,bisect_right
import math

def rank(values):
 ordered=sorted(x for x in values.values()if x is not None);n=len(ordered)
 return {p:None if x is None else F(bisect_left(ordered,x)+bisect_right(ordered,x)+1,2*n)for p,x in values.items()}
def calculate(opens,closes,pids):
 first={};second={}
 for i,p in enumerate(pids):
  missing_hist=any(not math.isfinite(float(opens[i,t]))or opens[i,t]<=0 for t in range(200))or any(not math.isfinite(float(closes[i,t]))or closes[i,t]<=0 for t in range(201));first[p]=None;second[p]=None
  if not missing_hist:
   x=[F.from_float(float(opens[i,t]))-F.from_float(float(closes[i,t]))for t in range(200)];y=[F.from_float(float(closes[i,t]))for t in range(1,201)];a=200*sum(v*v for v in x)-sum(x)**2;b=200*sum(v*v for v in y)-sum(y)**2;c=200*sum(v*w for v,w in zip(x,y))-sum(x)*sum(y)
   if a!=0 and b!=0:first[p]=F((c>0)-(c<0))*c*c/(a*b)
  if math.isfinite(float(opens[i,200]))and opens[i,200]>0 and math.isfinite(float(closes[i,200]))and closes[i,200]>0:second[p]=F.from_float(float(opens[i,200]))-F.from_float(float(closes[i,200]))
 a=rank(first);b=rank(second);return{'first_keys':first,'second_keys':second,'rank1':a,'rank2':b,'raw':{p:None if a[p]is None or b[p]is None else a[p]+b[p]for p in pids},'first_denominator':sum(v is not None for v in first.values()),'second_denominator':sum(v is not None for v in second.values())}

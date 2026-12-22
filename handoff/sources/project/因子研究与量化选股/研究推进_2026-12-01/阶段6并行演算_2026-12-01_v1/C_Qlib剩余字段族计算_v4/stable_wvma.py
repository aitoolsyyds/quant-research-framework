"""Explicit PROJECT repair for tiny relative-change cancellation, native diagnostic kept."""
from fractions import Fraction
from decimal import Decimal,localcontext
import math
VERSION='PROJECT_QLIB_WVMA_EXACT_RETURN_PARTIAL_SAMPLE_STD_v1'
def evaluate(inputs,window):
 if window not in [5,10,20,30,60]:raise ValueError('EXACT_DEFAULT_WINDOWS')
 close=inputs['close'];volume=inputs['volume'];weighted=[]
 for i,(c,v)in enumerate(zip(close,volume)):
  prev=None if not i else close[i-1]
  if c is None or prev is None or v is None or not all(math.isfinite(x)for x in [c,prev,v])or c<=0 or prev<=0 or v<0:weighted.append(None)
  else:weighted.append(abs(Fraction.from_float(float(c))/Fraction.from_float(float(prev))-1)*Fraction.from_float(float(v)))
 out=[];eps=Fraction.from_float(1e-12)
 for i in range(len(close)):
  vals=[x for x in weighted[max(0,i-window+1):i+1]if x is not None]
  if len(vals)<2:out.append(None);continue
  mean=sum(vals)/len(vals);variance=sum((x-mean)**2 for x in vals)/(len(vals)-1)
  with localcontext()as ctx:
   ctx.prec=80;std=(Decimal(variance.numerator)/Decimal(variance.denominator)).sqrt();den=mean+eps;value=std/(Decimal(den.numerator)/Decimal(den.denominator));out.append(float(value))
 return out

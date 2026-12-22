"""Independent Decimal160 / exact raw-moment reference. No production imports."""
from fractions import Fraction
from decimal import Decimal,localcontext
from bisect import bisect_left,bisect_right

def D(v):
 x=Fraction.from_float(float(v));return Decimal(x.numerator)/Decimal(x.denominator)

def scalar018(opens,closes):
 with localcontext()as ctx:
  ctx.prec=160;x=[D(v)for v in closes];y=[D(v)for v in opens];n=Decimal(10);sx=sum(x);sy=sum(y);xy=n*sum(a*b for a,b in zip(x,y))-sx*sy;xx=n*sum(a*a for a in x)-sx*sx;yy=n*sum(a*a for a in y)-sy*sy
  if xx==0 or yy==0:return None
  z=[abs(a-b)for a,b in zip(x[-5:],y[-5:])];m=sum(z)/5;variance=sum((a-m)**2 for a in z)/4
  return variance.sqrt()+(x[-1]-y[-1])+xy/(xx*yy).sqrt()

def scalar037(opens,closes):
 o=[Fraction.from_float(float(v))for v in opens];c=[Fraction.from_float(float(v))for v in closes];a=[o[i]-c[i]for i in range(200)];b=c[1:];n=200;sx=sum(a);sy=sum(b);xy=n*sum(x*y for x,y in zip(a,b))-sx*sy;xx=n*sum(x*x for x in a)-sx*sx;yy=n*sum(y*y for y in b)-sy*sy
 if xx==0 or yy==0:return None
 return Fraction((xy>0)-(xy<0))*xy*xy/(xx*yy),o[-1]-c[-1]

def ranks(values):
 z=sorted(x for x in values.values()if x is not None);n=len(z)
 return {p:None if x is None else Fraction(bisect_left(z,x)+bisect_right(z,x)+1,2*n)for p,x in values.items()}

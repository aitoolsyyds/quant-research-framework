"""Independent exact-input Fraction/Decimal80 formulas, no producer/native import."""
from fractions import Fraction as F
from decimal import Decimal,localcontext
import math

def answer(name,values,p):
 x=[F.from_float(float(v))for v in values];n=int(p['optInTimePeriod']);q=None
 if name in ['ROCP','ROCR','ROCR100']:q=F(0)if not x[0]else (x[-1]-x[0])/x[0]if name=='ROCP'else x[-1]/x[0]*(100 if name=='ROCR100'else 1)
 elif name=='MIDPOINT':q=(min(x)+max(x))/2
 elif name=='MEDIAN':s=sorted(x);q=s[n//2]if n%2 else(s[n//2-1]+s[n//2])/2
 elif name=='PERCENTILE':
  # Defaults50 and integer-percent artificial cases are exact. Not a claim for arbitrary floatingP boundary.
  k=min(n,max(1,math.ceil(F(str(p['optInPercentile']))*n/100)));q=sorted(x)[k-1]
 elif name=='PERCENTRANK':q=F(sum(v<x[-1]for v in x[:-1])*100,n)
 elif name in ['WMA','TRIMA']:
  w=list(range(1,n+1))if name=='WMA'else[min(i+1,n-i)for i in range(n)];q=sum(v*k for v,k in zip(x,w))/sum(w)
 elif name=='AVGDEV':mean=sum(x)/n;q=sum(abs(v-mean)for v in x)/n
 elif name in ['VAR','STDDEV']:q=sum(v*v for v in x)/n-(sum(x)/n)**2
 else:
  # Exact OLS normal equations independent of centered producer implementation.
  sx=F(n*(n-1),2);sxx=F(n*(n-1)*(2*n-1),6);sy=sum(x);sxy=sum(F(i)*v for i,v in enumerate(x));m=(n*sxy-sx*sy)/(n*sxx-sx*sx);b=(sy-m*sx)/n
  q=b if name=='LINEARREG_INTERCEPT'else m if name in ['LINEARREG_SLOPE','LINEARREG_ANGLE']else b+m*(n if name=='TSF'else n-1)
 with localcontext()as c:
  c.prec=80;d=Decimal(q.numerator)/Decimal(q.denominator)
  if name=='STDDEV':d=d.sqrt()*Decimal(str(p['optInNbDev']))
  if name=='LINEARREG_ANGLE':d=Decimal.from_float(math.atan(float(d))*180/math.pi)
 return d

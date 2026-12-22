"""Explicit same-formula project version; original source running arithmetic retained."""
from fractions import Fraction
VERSION='FOSC_FRESH_RATIONAL_OLS_SAME_FORMULA_v1'
def exact(values,period):
 assert len(values)>=period+1
 q=list(map(Fraction.from_float,values[-period-1:]));y=q[:-1];n=period;Sx=Fraction(n*(n-1),2);Sxx=Fraction(n*(n-1)*(2*n-1),6);Sy=sum(y);Sxy=sum(Fraction(i)*v for i,v in enumerate(y));m=(n*Sxy-Sx*Sy)/(n*Sxx-Sx*Sx);b=(Sy-m*Sx)/n
 return 100*(q[-1]-(b+m*n))/q[-1]if q[-1]else Fraction(0)
def compute(values,period):return float(exact(values,period))

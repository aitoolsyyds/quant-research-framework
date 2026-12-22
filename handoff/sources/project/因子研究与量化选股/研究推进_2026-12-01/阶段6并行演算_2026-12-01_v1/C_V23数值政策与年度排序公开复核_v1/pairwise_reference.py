"""Independent exact pairwise covariance identity for already transformed inputs.
For real future QA, raw field/time reconstruction must be separate as well.
"""
from fractions import Fraction as F

def answer(xs,ys):
 pairs=[(F(x),F(y))for x,y in zip(xs,ys)if x is not None and y is not None]
 if len(pairs)<6:return dict(state='SOURCE_NULL_LT6',slope=None)
 n=len(pairs);sx=sum((x for x,y in pairs),F(0));sy=sum((y for x,y in pairs),F(0));xx=F(0);xy=F(0)
 for i,(x,y)in enumerate(pairs):
  for a,b in pairs[:i]:xx+=(x-a)**2;xy+=(x-a)*(y-b)
 if xx==0:return dict(state='SINGULAR',slope=None)
 scale=max(F(1),*(abs(x)for x,y in pairs));disp=xx/(n*n*scale*scale)
 beta=xy/xx;alpha=(sy-beta*sx)/n
 return dict(state='MATHEMATICAL_FINITE',slope=beta,intercept=alpha,dispersion=disp,near_hold=disp<=F(1,10**16))

"""Independent Decimal120 direct (uncentered) DFT and atan reference.
Gauss-Legendre pi, not production Machin/Taylor interval code. Crosscheck only.
"""
from decimal import Decimal as D,localcontext
from functools import lru_cache
@lru_cache(maxsize=1)
def pi():
 with localcontext()as c:
  c.prec=130;a=D(1);b=1/D(2).sqrt();t=D(1)/4;p=D(1)
  for _ in range(9):old=a;a=(a+b)/2;b=(old*b).sqrt();t-=p*(old-a)**2;p*=2
  return +(a+b)**2/(4*t)
@lru_cache(maxsize=2048)
def weight(j,n):
 with localcontext()as c:
  c.prec=120;x=2*pi()*j/n;si=st=x;co=ct=D(1)
  for k in range(1,220):
   st=-st*x*x/((2*k)*(2*k+1));ct=-ct*x*x/((2*k-1)*(2*k));si+=st;co+=ct
   if abs(st)+abs(ct)<D('1e-130'):break
  return +si,+co
@lru_cache(maxsize=4096)
def project(window,n):
 with localcontext()as c:
  c.prec=120;s=z=D(0)
  for j,x in enumerate(window):si,co=weight(j,n);v=D(x);s+=si*v;z+=co*v
  return +s,+z

def atan(x):
 with localcontext()as c:
  c.prec=120
  if x<0:return -atan(-x)
  if x>1:return pi()/2-atan(1/x)
  k=0
  while x>D('.2'):x=x/(1+(1+x*x).sqrt());k+=1
  term=total=x
  for j in range(1,2000):
   term*=-x*x;delta=term/(2*j+1);total+=delta
   if abs(delta)<D('1e-130'):break
  return total*(2**k)

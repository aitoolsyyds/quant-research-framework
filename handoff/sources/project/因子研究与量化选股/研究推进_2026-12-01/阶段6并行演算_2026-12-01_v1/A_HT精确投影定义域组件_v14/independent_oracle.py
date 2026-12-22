"""Independent Moebius-product cyclotomic construction using sparse Fraction polynomials.
No import from production phase_domain.
"""
from fractions import Fraction as Q
from functools import lru_cache

def moebius(n):
 sign=1;p=2
 while p*p<=n:
  if n%p==0:
   n//=p;sign=-sign
   if n%p==0:return 0
  while n%p==0:n//=p
  p+=1
 return -sign if n>1 else sign

def multiply(a,b):
 out={}
 for i,x in a.items():
  for j,y in b.items():out[i+j]=out.get(i+j,Q(0))+x*y
 return {i:v for i,v in out.items()if v}
def division(a,b):
 a={i:Q(v)for i,v in a.items()if v};b={i:Q(v)for i,v in b.items()if v};q={};degree=max(b)
 while a and max(a)>=degree:
  k=max(a)-degree;v=a[max(a)]/b[degree];q[k]=q.get(k,Q(0))+v
  for j,w in b.items():
   ix=j+k;a[ix]=a.get(ix,Q(0))-v*w
   if not a[ix]:a.pop(ix)
 return q,a
@lru_cache(maxsize=50)
def cyclotomic(n):
 numerator={0:Q(1)};denominator={0:Q(1)}
 for d in range(1,n+1):
  if n%d:continue
  m=moebius(n//d)
  if m==1:numerator=multiply(numerator,{0:Q(-1),d:Q(1)})
  elif m==-1:denominator=multiply(denominator,{0:Q(-1),d:Q(1)})
 q,r=division(numerator,denominator);assert not r;return q

def zero(window,N):
 coefficients={i:Q(v)for i,v in enumerate(window)if v};q,r=division(coefficients,cyclotomic(N));return not r

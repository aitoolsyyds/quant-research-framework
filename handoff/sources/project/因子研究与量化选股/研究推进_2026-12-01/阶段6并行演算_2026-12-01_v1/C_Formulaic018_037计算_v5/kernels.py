from fractions import Fraction as F
from math import isqrt

def moments(x,y):
 if len(x)!=len(y)or len(x)<2:return None
 a=sum(x)/len(x);b=sum(y)/len(y);dx=[v-a for v in x];dy=[v-b for v in y];xx=sum(v*v for v in dx);yy=sum(v*v for v in dy)
 if xx==0 or yy==0:return None
 return sum(v*w for v,w in zip(dx,dy)),xx,yy

def square_root_if_rational(x):
 if x<0:raise ValueError('NEGATIVE_RADICAND')
 a=isqrt(x.numerator);b=isqrt(x.denominator)
 return F(a,b)if a*a==x.numerator and b*b==x.denominator else None

def canonical(base,terms):
 # Only identities proven by exact integer square tests; no numeric tie tolerance.
 terms=sorted(terms);out=[]
 for rad,coef in terms:
  if not coef:continue
  root=square_root_if_rational(rad)
  if root is not None:base+=coef*root;continue
  matched=False
  for i,(r,c)in enumerate(out):
   ratio=square_root_if_rational(rad/r)
   if ratio is not None:out[i]=(r,c+coef*ratio);matched=True;break
  if not matched:out.append((rad,coef))
 return base,tuple((r,c)for r,c in out if c)

def sqrt_interval(x,digits=80):
 scale=10**digits;n=x.numerator*scale*scale;d=x.denominator;k=isqrt(n//d);lo=F(k,scale);return lo,lo if k*k*d==n else F(k+1,scale)

def interval(expr,digits=80):
 q,terms=expr;lo=hi=q
 for rad,coef in terms:
  a,b=sqrt_interval(rad,digits)
  if coef>=0:lo+=coef*a;hi+=coef*b
  else:lo+=coef*b;hi+=coef*a
 return lo,hi

def component018(opens,closes):
 assert len(opens)==len(closes)==10
 o=list(map(F.from_float,map(float,opens)));c=list(map(F.from_float,map(float,closes)));co=[a-b for a,b in zip(c,o)];a=[abs(x)for x in co[-5:]];mean=sum(a)/5;variance=sum((x-mean)**2 for x in a)/4;ms=moments(c,o)
 if ms is None:return None
 xy,xx,yy=ms;rho2=xy*xy/(xx*yy);return canonical(co[-1],[(variance,F(1)),(rho2,F(1 if xy>0 else-1 if xy<0 else 0))])

def component037(opens,closes):
 assert len(opens)==len(closes)==201
 o=list(map(F.from_float,map(float,opens)));c=list(map(F.from_float,map(float,closes)));ms=moments([a-b for a,b in zip(o[:-1],c[:-1])],c[1:])
 if ms is None:return None
 xy,xx,yy=ms;return (1 if xy>0 else-1 if xy<0 else 0)*xy*xy/(xx*yy),o[-1]-c[-1]

def rank(values):
 out={p:None for p in values};items=sorted((v,p)for p,v in values.items()if v is not None);n=len(items);i=0
 while i<n:
  j=i+1
  while j<n and items[j][0]==items[i][0]:j+=1
  q=F(i+j+1,2*n)
  for k in range(i,j):out[items[k][1]]=q
  i=j
 return out

def rank018(expressions):
 bounds={p:interval(x)for p,x in expressions.items()if x is not None};groups={}
 for p,x in expressions.items():
  if x is not None:groups.setdefault(x,[]).append(p)
 ordered=sorted(groups,key=lambda x:interval(x)[0]);prev=None
 for x in ordered:
  lo,hi=interval(x)
  if prev is not None and prev>=lo:raise ValueError('UNPROVEN_DISTINCT_ROOT_ORDER')
  prev=hi
 count=sum(len(ps)for ps in groups.values());out={p:None for p in expressions};at=0
 for x in ordered:
  ps=groups[x];q=F(2*at+len(ps)+1,2*count)
  for p in ps:out[p]=-q
  at+=len(ps)
 return out,bounds,{'full_denominator':len(expressions),'valid_denominator':count,'exact_symbolic_groups':len(groups),'distinct_interval_boundaries_proven':max(len(groups)-1,0),'interval_digits':80}

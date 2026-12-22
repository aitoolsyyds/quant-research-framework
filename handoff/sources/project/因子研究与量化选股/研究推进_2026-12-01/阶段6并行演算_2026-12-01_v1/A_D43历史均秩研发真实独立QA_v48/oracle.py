"""Independent literal/rational operators. Never imports D43/D38 predictors."""
from decimal import Decimal as D,localcontext
from fractions import Fraction as F
from datetime import date
import math

def mi(s):
 d=date.fromisoformat(str(s)[:10]);return d.year*12+d.month-1

def terciles(values):
 finite=sorted(float(v)for v in values if v is not None);edges=[]
 for q in [0.,1/3.,2/3.,1.]:
  j=(len(finite)-1)*q;k=math.floor(j);w=j-k;a=finite[k];b=finite[min(k+1,len(finite)-1)]
  v=a+(b-a)*w if w<.5 else b-(b-a)*(1-w)
  if v not in edges:edges.append(v)
 return [None if v is None else next((i for i in range(1,len(edges))if float(v)<=edges[i]),None)for v in values],edges

def ordinal(values):
 # Source accepted profile: descending exact revenue ratio, native ID tie break.
 pairs=sorted(values.items(),key=lambda x:(-x[1],int(x[0].split(':')[1])))
 return {sid:i+1 for i,(sid,_)in enumerate(pairs)}

def ols(xs,ys):
 pairs=[(x,y)for x,y in zip(xs,ys)if x is not None and y is not None]
 if len(pairs)<6:return None,'SOURCE_NULL_LT6_VALID_PAIRS',len(pairs)
 with localcontext()as c:
  c.prec=110;n=D(len(pairs));sx=sum(x for x,y in pairs);sy=sum(y for x,y in pairs);sxx=sum(x*x for x,y in pairs);sxy=sum(x*y for x,y in pairs);det=n*sxx-sx*sx
  if not det:return None,'HELD_SINGULAR',len(pairs)
  dispersion=det/(n*n*max(D(1),*(abs(x)for x,y in pairs))**2)
  if dispersion<=D('1e-16'):return None,'HELD_NEAR_SINGULAR',len(pairs)
  beta=(n*sxy-sx*sy)/det;intercept=(sy-beta*sx)/n
  return(beta,intercept),'FINITE',len(pairs)

def gamma_history(annual):
 # annual sorted by true fiscal label. Pairdrop after last8 positions; lag1..5.
 with localcontext()as c:
  c.prec=110;X=[];Y=[];years=[a['year']for a in annual]
  for i,a in enumerate(annual):
   rev,rnd,usd=a['revenue'],a['rnd'],a['revenueusd'];prev=annual[i-1]['revenueusd']if i else None
   X.append((1+rnd/rev).ln()if rev is not None and rnd is not None and rev>0 and rnd>=0 else None)
   Y.append(usd.ln()-prev.ln()if usd is not None and prev is not None and usd>0 and prev>0 else None)
  t=len(annual)-1;positions=list(range(max(0,t-7),t+1));start=t
  while start>0 and years[start]-years[start-1]==1:start-=1
  freqpos=list(range(max(start,t-7),t+1));gs=[]
  for lag in range(1,6):
   freq=F(sum(i>=lag and X[i-lag]is not None and X[i-lag]>0 for i in freqpos),len(freqpos))if len(freqpos)>=6 else None
   if freq is not None and freq<F(1,2):gs.append({'lag':lag,'beta':None,'status':'SOURCE_NULL_LOW_RD_FREQUENCY','frequency':str(freq)});continue
   fit,status,n=ols([X[i-lag]if i>=lag else None for i in positions],[Y[i]for i in positions]);gs.append(dict(lag=lag,beta=fit[0]if fit else None,intercept=fit[1]if fit else None,status=status,n=n,frequency=str(freq)))
  if any(g['status'].startswith('HELD')for g in gs):return None,gs
  finite=[g['beta']for g in gs if g['beta']is not None];return sum(finite)/D(len(finite))if finite else None,gs

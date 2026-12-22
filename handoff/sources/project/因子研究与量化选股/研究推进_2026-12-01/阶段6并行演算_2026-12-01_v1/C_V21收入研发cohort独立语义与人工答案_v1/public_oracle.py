"""Artificial-only exact answers; no D math/import, no input data read.
OLS fixtures are powers of two: common log(2) cancels analytically, so slope
is an exact rational centered covariance/variance. No precision contest.
"""
from fractions import Fraction as F
from datetime import datetime

def ordinal_ratio_rank(values,pool):
    valid=sorted([(F(values[p]),int(p))for p in pool if values.get(p)is not None],key=lambda v:(-v[0],v[1]))
    out={p:None for p in pool}
    for i,(_,p)in enumerate(valid,1):out[p]=i
    return out

def growth_ratio(current,old):return F(current)/F(old)if current is not None and old is not None and current>0 and old>0 else None

def weighted_history(ranks,pid,carrier=True,eligible=True):
    if not carrier or not eligible:return None
    v=[r.get(pid)for r in ranks]
    if len(v)!=5 or any(x is None for x in v):return None
    return sum((F(w)*x for w,x in zip([5,4,3,2,1],v)),F(0))/15

def slope_exact(xs,ys):
    pairs=[(F(x),F(y))for x,y in zip(xs,ys)if x is not None and y is not None]
    if len(pairs)<6:return None,'LT6'
    n=len(pairs);mx=sum((p[0]for p in pairs),F(0))/n;my=sum((p[1]for p in pairs),F(0))/n
    xx=sum(((x-mx)**2 for x,y in pairs),F(0))
    if xx==0:return None,'SINGULAR_PROJECT_HOLD'
    return sum(((x-mx)*(y-my)for x,y in pairs),F(0))/xx,'FINITE'

def rowlag_rolling_gamma(x,y,years,t,lag):
    # Author OLS window is last8 annual row positions, not last8 valid pairs or FYs.
    positions=list(range(max(0,t-7),t+1))
    xs=[x[i-lag]if i>=lag else None for i in positions];ys=[y[i]for i in positions]
    gamma,state=slope_exact(xs,ys)
    # Frequency: independent consecutive-FY segmentation; lagX still global rowlag.
    start=t
    while start>0 and years[start]-years[start-1]<=1:start-=1
    fpos=list(range(max(start,t-7),t+1))
    frequency=sum(i>=lag and x[i-lag]is not None and x[i-lag]>0 for i in fpos)/F(len(fpos))if len(fpos)>=6 else None
    if frequency is not None and frequency<F(1,2):return None,'FREQUENCY_LT_HALF',frequency
    return gamma,state,frequency

def mean_available(gamma):
    v=[x for x in gamma if x is not None]
    return sum(v,F(0))/len(v)if v else None

def choose_asof(rows,clock):
    available=[r for r in rows if datetime.fromisoformat(r['available'])<=datetime.fromisoformat(clock)]
    if not available:return None
    latest=max(available,key=lambda r:r['available'])
    return latest['value']if latest['valid']else None

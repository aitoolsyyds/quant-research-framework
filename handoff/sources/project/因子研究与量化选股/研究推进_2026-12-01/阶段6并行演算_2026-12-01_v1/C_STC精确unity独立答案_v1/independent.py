"""Exact rational STC answer via expanded geometric weights; no A imports.

EMA at 49+k = beta**k * (seed + alpha*sum(x[49+j]/beta**j,j=1..k)).
Half smoother at k = 2**(-k) * (first + sum(2**(j-1)*f[j],j=1..k)).
Incrementally accumulate weighted sums, never recur EMA states.
"""
from fractions import Fraction as F
import math

PROFILE='PROJECT_STC_IDEAL_RATIONAL_UNITY_EMA_FIXEDSEED_V1'

def exact_values(values):
    out=[]
    for x in values:
        if x is None or isinstance(x,bool):raise ValueError('STRICT_PREFIX_MISSING_OR_NONNUMERIC')
        if isinstance(x,float):
            if not math.isfinite(x):raise ValueError('STRICT_PREFIX_NONFINITE')
            out.append(F.from_float(x))
        elif isinstance(x,(int,F)):out.append(F(x))
        else:raise ValueError('UNSUPPORTED_NUMERIC_TYPE')
    return out

def ema_weighted(x,period):
    if len(x)<50:return []
    seed=sum(x[50-period:50],F(0))/period
    a=F(2,period+1);b=1-a
    weighted=seed;power=F(1);out=[seed]
    for v in x[50:]:
        power*=b
        weighted+=a*v/power
        out.append(power*weighted)
    return out

def half_weighted(v):
    if not v:return []
    weighted=v[0];power=1;out=[v[0]]
    for value in v[1:]:
        power*=2;weighted+=(power//2)*value;out.append(weighted/power)
    return out

def stage(v):
    fractions=[];last=F(0);branches=[]
    for end in range(9,len(v)):
        window=v[end-9:end+1];lo=min(window);hi=max(window)
        branches.append('POSITIVE_RANGE'if hi>lo else'ZERO_RANGE_HOLD')
        if hi>lo:last=100*(v[end]-lo)/(hi-lo)
        fractions.append(last)
    return half_weighted(fractions),fractions,branches

def calculate(values):
    x=exact_values(values)
    f=ema_weighted(x,23);s=ema_weighted(x,50)
    macd=[a-b for a,b in zip(f,s)]
    pf,k1,b1=stage(macd);out,k2,b2=stage(pf)
    return dict(profile=PROFILE,begin=67,macd=macd,pf=pf,k1=k1,k2=k2,stage1_branch=b1,stage2_branch=b2,output=out)

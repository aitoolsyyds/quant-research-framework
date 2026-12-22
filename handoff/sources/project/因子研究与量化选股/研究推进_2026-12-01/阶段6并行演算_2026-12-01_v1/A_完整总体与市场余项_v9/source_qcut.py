"""Source API profile plus independent scalar reconstruction and exact-math diagnostic."""
from bisect import bisect_left
from fractions import Fraction as F
import math
import pandas as pd
import numpy as np
PROFILE='PANDAS_3_1_1_NUMPY_2_5_5_QCUT_LABELS_FALSE_DUPLICATES_DROP_v1'

def finite_values(values):
    out=[]
    for value in values:
        if value is None or math.isnan(float(value)):out.append(None)
        elif not math.isfinite(float(value)):raise ValueError('INFINITE_MARGINAL_NOT_REGISTERED')
        else:out.append(float(value))
    return out

def source(values,q):
    if pd.__version__!='3.1.1'or np.__version__!='2.5.5':raise ValueError('QCUT_SOURCE_PROFILE_ENV_DRIFT')
    if q not in [3,5,10]:raise ValueError('UNREGISTERED_QUANTILE_COUNT')
    vals=finite_values(values);codes,bins=pd.qcut(pd.Series(vals,dtype=float),q=q,labels=False,duplicates='drop',retbins=True)
    return [None if pd.isna(v)else int(v)+1 for v in codes],list(map(float,bins))

def scalar_source_reference(values,q):
    # Separate scalar specification of observed source: rounded-up linspace levels,
    # virtual rank, NumPy's two-sided lerp, unique edges, right-closed cuts.
    vals=finite_values(values);ordered=sorted(v for v in vals if v is not None)
    if not ordered:return [None]*len(vals),[]
    levels=[i*(1./q)for i in range(q+1)];levels[-1]=1.
    for i,p in enumerate(levels):
        if q*p!=i:levels[i]=math.nextafter(p,1.)
    edges=[]
    for p in levels:
        pos=(len(ordered)-1)*p;lo=int(math.floor(pos));hi=min(lo+1,len(ordered)-1);t=pos-lo;a,b=ordered[lo],ordered[hi];delta=b-a
        edge=b-delta*(1-t)if t>=.5 else a+delta*t
        if not edges or edge!=edges[-1]:edges.append(edge)
    return classify(vals,edges),edges

def classify(values,edges):
    if len(edges)<2:return [None]*len(values)
    out=[]
    for v in values:
        if v is None:out.append(None);continue
        idx=bisect_left(edges,v)
        if v==edges[0]:idx=1
        out.append(idx if 0<idx<len(edges)else None)
    return out

def exact_math_reference(values,q):
    vals=finite_values(values);ordered=sorted(F.from_float(v)for v in vals if v is not None)
    if not ordered:return [None]*len(vals),[]
    edges=[]
    for i in range(q+1):
        pos=F(i*(len(ordered)-1),q);lo=pos.numerator//pos.denominator;hi=min(lo+1,len(ordered)-1);g=pos-lo;edge=(1-g)*ordered[lo]+g*ordered[hi]
        if not edges or edge!=edges[-1]:edges.append(edge)
    return classify([F.from_float(v)if v is not None else None for v in vals],edges),edges

def momrev(mom6,mom36):
    a,b=source(mom6,5)[0],source(mom36,5)[0]
    return [1 if x==5 and y==1 else 0 if x==1 and y==5 else None for x,y in zip(a,b)],a,b

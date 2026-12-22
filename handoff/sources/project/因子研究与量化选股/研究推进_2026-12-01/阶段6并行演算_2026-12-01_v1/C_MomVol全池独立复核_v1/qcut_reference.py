"""Scalar reconstruction of installed pandas3.1.1/NumPy2.5.5 quantile source profile."""
import math

def qcut_scalar(values,bins):
    clean=[None if x is None or math.isnan(float(x)) else float(x) for x in values]
    if any(x is not None and not math.isfinite(x) for x in clean):raise ValueError('nonfinite marginal')
    ordered=sorted(x for x in clean if x is not None)
    if not ordered:return [None]*len(clean),[]
    step=1./bins;edges=[]
    for index in range(bins+1):
        level=1. if index==bins else index*step
        if bins*level!=index:level=math.nextafter(level,1.)
        position=(len(ordered)-1)*level;left=int(math.floor(position));right=min(left+1,len(ordered)-1);weight=position-left
        a,b=ordered[left],ordered[right]
        value=b-(b-a)*(1-weight)if weight>=.5 else a+(b-a)*weight
        if not edges or value!=edges[-1]:edges.append(value)
    labels=[]
    for value in clean:
        if value is None or len(edges)<2:labels.append(None);continue
        lo,hi=0,len(edges)
        while lo<hi:
            mid=(lo+hi)//2
            if edges[mid]<value:lo=mid+1
            else:hi=mid
        position=1 if value==edges[0] else lo
        labels.append(position if 0<position<len(edges)else None)
    return labels,edges

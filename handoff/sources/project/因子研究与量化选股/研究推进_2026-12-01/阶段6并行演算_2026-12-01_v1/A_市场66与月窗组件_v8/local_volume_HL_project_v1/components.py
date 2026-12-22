"""Explicit local project components; original-source recipe gaps stay open."""
from math import fsum,log,sqrt,exp,isfinite
from collections import defaultdict

def month_number(key):
    y,m=map(int,key[:7].split('-'));return (y-1960)*12+m-1

def volume_trend(months,target):
    rows=sorted((m,v) for m,v in months if m<=target)
    observed=rows[-60:]
    calendar=[(m,v) for m,v in rows if month_number(m)>=month_number(target)-59]
    fit=[(float(month_number(m)),v) for m,v in observed if v is not None]
    means=[v for m,v in calendar if v is not None]
    if len(fit)<30 or len(means)<30:
        return {'status':'INSUFFICIENT_MONTHS','raw':None,'ols_valid':len(fit),'calendar_mean_valid':len(means)}
    xbar=fsum(x for x,y in fit)/len(fit);ybar=fsum(y for x,y in fit)/len(fit)
    den=fsum((x-xbar)**2 for x,y in fit)
    slope=fsum((x-xbar)*(y-ybar) for x,y in fit)/den if den else None
    mean=fsum(means)/len(means)
    raw=slope/mean if slope is not None and mean!=0 else None
    return {'status':'VALID' if raw is not None else 'ZERO_OR_UNDEFINED_DENOMINATOR','raw':raw,'slope':slope,'mean':mean,'ols_valid':len(fit),'calendar_mean_valid':len(means),'ols_months':[m for m,v in observed],'mean_months':[m for m,v in calendar]}

def clean_high_low(rows):
    out=[];anchor=None
    for r in sorted(rows,key=lambda r:r['date']):
        h,l,p,v=r['high'],r['low'],r['close'],r['volume']
        invalid=v==0 or l<=0 or h<=0 or l==h
        h,l=(None,None) if invalid else (h,l)
        replace=l is None
        if l is not None and l>0 and h>l:anchor=(l,h)
        reset=0
        if replace and anchor is not None:
            lo,hi=anchor
            if lo<=p<=hi:l,h=lo,hi;reset=1
            elif p<lo:l,h=p,hi-(lo-p);reset=2
            elif p>hi:l,h=lo+(p-hi),p;reset=3
        if l is not None and l!=0 and h/l>8:l=h=None
        out.append({**r,'clean_low':l,'clean_high':h,'hlreset':reset})
    return out

def cs_hl(rows,target):
    cleaned=clean_high_low(rows);prior=None;daily=[]
    const=3-2*sqrt(2);k2=sqrt(8/3.141592653589793)
    for r in cleaned:
        h,l=r['clean_high'],r['clean_low'];ht,lt=h,l
        if prior is not None and h is not None and l is not None and prior['close']>0:
            p=prior['close']
            if p<l:ht=h-(l-p);lt=p
            elif p>h:ht=p;lt=l+(p-h)
        ph=prior['clean_high'] if prior else None;pl=prior['clean_low'] if prior else None
        hs=[x for x in [ht,ph] if x is not None];ls=[x for x in [lt,pl] if x is not None]
        h2=max(hs) if hs else None;l2=min(ls) if ls else None
        beta=log(ht/lt)**2+log(ph/pl)**2 if lt is not None and lt>0 and pl is not None and pl>0 else None
        gamma=log(h2/l2)**2 if l2 is not None and l2>0 else None
        spread=sigma=None
        if beta is not None and gamma is not None:
            alpha=((sqrt(2)-1)*sqrt(beta))/const-sqrt(gamma/const)
            z=exp(1.)**alpha;spread=max(2*(z-1)/(1+z),0.)
            sigma=max((sqrt(beta/2)-sqrt(beta))/(k2*const)+sqrt(gamma/(k2*k2*const)),0.)
        daily.append({**r,'high_t':ht,'low_t':lt,'high_lag':ph,'low_lag':pl,'high_2d':h2,'low_2d':l2,'beta':beta,'gamma':gamma,'spread':spread,'sigma':sigma})
        prior=r
    current=[r for r in daily if r['date'][:7]==target]
    s=[r['spread'] for r in current if r['spread'] is not None]
    v=[r['sigma'] for r in current if r['sigma'] is not None]
    valid=len(s)>10
    return {'status':'VALID' if valid else 'INSUFFICIENT_SPREAD_COUNT','spread':fsum(s)/len(s) if valid else None,'sigma':fsum(v)/len(v) if valid and v else None,'spread_count':len(s),'sigma_count':len(v),'daily':daily}

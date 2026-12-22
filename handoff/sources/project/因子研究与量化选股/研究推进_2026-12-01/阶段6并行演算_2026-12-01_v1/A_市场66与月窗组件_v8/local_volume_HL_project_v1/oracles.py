"""Separate exact OLS and Decimal state/formula answers; no producer import."""
from fractions import Fraction as F
from decimal import Decimal as D,localcontext

def mk(key):
    y,m=map(int,key[:7].split('-'));return (y-1960)*12+m-1

def volume_answer(months,target):
    rows=sorted((m,v) for m,v in months if m<=target)
    fit=[(F(mk(m)),F(v)) for m,v in rows[-60:] if v is not None]
    mean=[F(v) for m,v in rows if mk(m)>=mk(target)-59 and v is not None]
    if len(fit)<30 or len(mean)<30:return None
    n=len(fit);sx=sum(x for x,y in fit);sy=sum(y for x,y in fit)
    slope=(n*sum(x*y for x,y in fit)-sx*sy)/(n*sum(x*x for x,y in fit)-sx*sx)
    mu=sum(mean)/len(mean)
    return slope/mu if mu else None

def cs_answer(rows,target,precision=100):
    # Independently retain last valid HL pair, perform the three explicit repair cases,
    # then use exact binary64 supplied values in arbitrary precision formula arithmetic.
    with localcontext() as ctx:
        ctx.prec=precision
        decimal=lambda x:D.from_float(float(x))
        cleaned=[];last_l=last_h=None
        for r in sorted(rows,key=lambda z:z['date']):
            l,h,c,v=map(decimal,[r['low'],r['high'],r['close'],r['volume']])
            usable=v!=0 and l>0 and h>0 and l!=h
            if usable:
                if h>l:last_l,last_h=l,h
            elif last_l is not None:
                if c<last_l:l,h=c,c+last_h-last_l
                elif c>last_h:l,h=c+last_l-last_h,c
                else:l,h=last_l,last_h
            else:l=h=None
            if l is not None and l!=0 and h/l>8:l=h=None
            cleaned.append((r['date'],l,h,c))
        spreads=[];sigmas=[];daily=[];prior=None
        rt2=D(2).sqrt();a=D(3)-2*rt2;k=(D(8)/decimal(3.141592653589793)).sqrt()
        for day,l,h,c in cleaned:
            ll,hh,pc=(prior[1],prior[2],prior[3]) if prior else (None,None,None)
            L,H=l,h
            if pc is not None and pc>0 and l is not None:
                if pc<l:L,H=pc,h-l+pc
                elif pc>h:L,H=l+pc-h,pc
            highs=[z for z in [H,hh] if z is not None];lows=[z for z in [L,ll] if z is not None]
            low2=min(lows) if lows else None;high2=max(highs) if highs else None
            spread=sigma=None
            if L is not None and L>0 and ll is not None and ll>0 and low2 is not None and low2>0:
                B=(H/L).ln()**2+(hh/ll).ln()**2;G=(high2/low2).ln()**2
                alpha=((rt2-1)*B.sqrt())/a-(G/a).sqrt()
                # Original helper exponent base is binary64 exp(1), not an unexplained new literal e.
                e=D.from_float(2.718281828459045);ex=(alpha*e.ln()).exp()
                spread=max(2*(ex-1)/(1+ex),D(0))
                sigma=max(((B/2).sqrt()-B.sqrt())/(k*a)+(G/(k*k*a)).sqrt(),D(0))
                if day[:7]==target:spreads.append(spread);sigmas.append(sigma)
            daily.append({'date':day,'spread':spread,'sigma':sigma})
            prior=(day,l,h,c)
        valid=len(spreads)>10
        return {'spread':sum(spreads,D(0))/len(spreads) if valid else None,'sigma':sum(sigmas,D(0))/len(sigmas) if valid else None,'count':len(spreads),'daily':daily}

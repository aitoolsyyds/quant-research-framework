"""Bounded independent STC reference; all other17 definitions delegate frozen oracle.
Exact rational aligned EMA line, Decimal100 twice-stochastic smoothing.
No native C or source double operations reused for reference.
"""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import importlib.util
from decimal import Decimal,localcontext
from fractions import Fraction
BASE=Path(__file__).resolve().parent.parent
s=importlib.util.spec_from_file_location('frozen_v6_math',BASE/'oracle.py');old=importlib.util.module_from_spec(s);s.loader.exec_module(old)
def stc(values,p,precision=100):
    with localcontext()as ctx:
        ctx.prec=precision;f=int(p['optInFastPeriod']);s=int(p['optInSlowPeriod']);cy=int(p['optInCyclePeriod']);f,s=min(f,s),max(f,s);xx=[Fraction.from_float(v)for v in values]
        def fe(v,n):
            z=sum(v[:n])/n;out=[z];k=Fraction(2,n+1)
            for a in v[n:]:z+=k*(a-z);out.append(z)
            return out
        mac=[a-b for a,b in zip(fe(xx[s-f:],f),fe(xx,s))]
        mac=[Decimal(v.numerator)/Decimal(v.denominator)for v in mac]
        def smooth(v):
            frac=Decimal(0);z=Decimal(0);out=[]
            for t in range(cy-1,len(v)):
                win=v[t-cy+1:t+1];lo=min(win);hi=max(win)
                if hi>lo:frac=100*(v[t]-lo)/(hi-lo)
                z=frac if t==cy-1 else (z+frac)/2;out.append(z)
            return out
        return s-1+2*(cy-1),[[v]for v in smooth(smooth(mac))]
def series(name,values,p,lookback,kind):
    if name=='stc':return stc(values,p)
    return old.series(name,values,p,lookback,kind)

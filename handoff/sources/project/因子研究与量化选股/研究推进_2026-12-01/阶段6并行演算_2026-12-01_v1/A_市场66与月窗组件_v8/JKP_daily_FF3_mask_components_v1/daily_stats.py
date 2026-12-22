"""Named-project JKP shared stats; source windows/guards frozen separately."""
from math import fsum,sqrt,isfinite
from fractions import Fraction as F
from decimal import Decimal as D,localcontext

def sample_std(x):
    if len(x)<2:return None
    mu=fsum(x)/len(x);return sqrt(fsum((v-mu)**2 for v in x)/(len(x)-1))

def nonconstant(x):
    s=sample_std(x)
    return s is not None and s>1e-6 and sum(v==0 for v in x)/len(x)<.9

def calculate(base):
    current=[r for r in base if r['date'][:7]=='2020-12'];annual=[r for r in base if '2020-01'<=r['date'][:7]<='2020-12'];six=[r for r in base if '2020-07'<=r['date'][:7]<='2020-12']
    r=[v['ret']for v in current];r12=[v['ret']for v in annual];r6=[v['ret']for v in six]
    rmax1=rmax5=None
    if len(current)>=15 and nonconstant(r):rmax1=max(r);rmax5=fsum(sorted(r,reverse=True)[:5])/5
    vol=sample_std([v['ret_exc']for v in annual])if len(annual)>=120 and nonconstant(r12)else None
    ratio=rmax5/vol if rmax5 is not None and vol is not None and vol>0 else None
    d=[v for v in six if v['dolvol']is not None];usable=[v for v in d if v['dolvol']!=0]
    ami=fsum(abs(v['ret'])/v['dolvol']*1e6 for v in usable)/len(usable)if len(six)>=60 and len(d)>=60 and usable and nonconstant(r6)else None
    return {'rmax1_21d':rmax1,'rmax5_21d':rmax5,'rmax5_rvol_21d':ratio,'ami_126d':ami,'rvol_252d':vol,'counts':{'rmax_ret_exc':len(current),'rvol_ret_exc':len(annual),'ami_ret_exc':len(six),'ami_dolvol_nonnull':len(d),'ami_positive_dolvol':len(usable)}}

def independent(base):
    q=lambda v:F.from_float(v)
    def var(xs):
        n=len(xs)
        if n<2:return None
        s=sum(xs,F(0));return (sum(v*v for v in xs)-s*s/n)/(n-1)
    def good(xs):
        vv=var(xs)
        return vv is not None and vv>q(1e-6)**2 and sum(v==0 for v in xs)*10<len(xs)*9
    groups=[[r for r in base if r['date'][:7]=='2020-12'],[r for r in base if '2020-01'<=r['date'][:7]<='2020-12'],[r for r in base if '2020-07'<=r['date'][:7]<='2020-12']]
    r1,r12,r6=[[q(r['ret'])for r in g]for g in groups];mx=top=vol=ami=None
    if len(r1)>=15 and good(r1):mx=max(r1);top=sum(sorted(r1)[-5:],F(0))/5
    with localcontext()as ctx:
        ctx.prec=100
        dec=lambda x:D(x.numerator)/D(x.denominator)
        if len(r12)>=120 and good(r12):vol=dec(var([q(r['ret_exc'])for r in groups[1]])).sqrt()
        d=[r for r in groups[2]if r['dolvol']is not None];a=[r for r in d if r['dolvol']!=0]
        if len(r6)>=60 and len(d)>=60 and a and good(r6):ami=dec(sum((abs(q(r['ret']))/q(r['dolvol'])*1000000 for r in a),F(0))/len(a))
        return {'rmax1_21d':dec(mx)if mx is not None else None,'rmax5_21d':dec(top)if top is not None else None,'rmax5_rvol_21d':dec(top)/vol if top is not None and vol is not None and vol>0 else None,'ami_126d':ami,'rvol_252d':vol}

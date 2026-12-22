"""Small independent Fraction statistical identities; not D code or a new engine."""
from fractions import Fraction as F
from decimal import Decimal,localcontext
class Issue(Exception):pass

def mean_variance(values):
    n=len(values)
    if n<2:raise Issue('sample n<2')
    mean=sum(values,F(0))/n
    return mean,sum(((x-mean)**2 for x in values),F(0))/(n-1)

def decimal(v):return Decimal(v.numerator)/Decimal(v.denominator)

def stats_from_ratios(values):
    observed=[v for v in values if v is not None]
    if len(observed)<8:raise Issue('SOURCE_VOLQ_N_LT8')
    mean,var=mean_variance(observed)
    with localcontext()as ctx:
        ctx.prec=120
        return decimal(var).sqrt(),dict(n=len(observed),mean=mean,variance=var)

def sales_surprise(current_change,old_changes):
    observed=[v for v in old_changes if v is not None]
    if len(observed)<=6:raise Issue('SOURCE_SURPRISE_N_NOT_GT6')
    mean,var=mean_variance(observed)
    if var==0:raise Issue('SOURCE_SURPRISE_OLD_SD_ZERO')
    with localcontext()as ctx:
        ctx.prec=120
        return decimal(current_change-mean)/decimal(var).sqrt(),dict(n=len(observed),mean=mean,variance=var)

if __name__=='__main__':
    assert mean_variance([F(1),F(2),F(3)])==(F(2),F(1))
    assert stats_from_ratios([F(1)]*8+[None]*8)[0]==0
    for fun in [lambda:stats_from_ratios([F(1)]*7+[None]*9),lambda:sales_surprise(F(2),[F(1)]*6),lambda:sales_surprise(F(2),[F(1)]*7)]:
        try:fun()
        except Issue:pass
        else:raise AssertionError('missing/domain boundary escaped')
    current=F(-16);past=[F(-8*k-16)for k in range(1,9)]
    _,stats=sales_surprise(current,past)
    assert stats==dict(n=8,mean=F(-52),variance=F(384))
    print('PASS_ARTIFICIAL_IDENTITIES:ddof1,8of16,zeroSDvalid,7requiredforSU,shiftedpast8,nofuturecurrentinmean')

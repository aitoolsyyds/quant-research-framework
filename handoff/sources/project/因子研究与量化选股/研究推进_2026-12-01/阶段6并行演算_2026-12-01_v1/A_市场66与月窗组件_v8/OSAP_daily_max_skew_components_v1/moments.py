from math import fsum,sqrt
from fractions import Fraction as F
from decimal import Decimal as D,localcontext

def calculate(values,ndays):
    valid=[v for v in values if v is not None]
    maximum=max(valid)if valid else None
    if ndays<15:return maximum,None,'INSUFFICIENT_SOURCE_MONTH_ROWS'
    if not valid:return maximum,None,'NO_VALID_RETURN'
    center=fsum(valid)/len(valid);m2=fsum((v-center)**2 for v in valid)/len(valid)
    if m2==0:return maximum,None,'ZERO_VARIANCE_UNDEFINED'
    m3=fsum((v-center)**3 for v in valid)/len(valid)
    return maximum,m3/(m2*sqrt(m2)),'VALID'

def independent_skew(values):
    nums=[F.from_float(v)for v in values if v is not None]
    if not nums:return None
    mu=sum(nums,F(0))/len(nums);second=sum((v-mu)**2 for v in nums)/len(nums)
    if not second:return None
    third=sum((v-mu)**3 for v in nums)/len(nums)
    with localcontext()as ctx:
        ctx.prec=100
        v=D(second.numerator)/D(second.denominator);w=D(third.numerator)/D(third.denominator)
        return w/(v*v.sqrt())

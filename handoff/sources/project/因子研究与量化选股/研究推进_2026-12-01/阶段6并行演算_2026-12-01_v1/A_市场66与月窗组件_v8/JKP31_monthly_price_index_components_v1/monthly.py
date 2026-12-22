"""31 source-associated registered windows over a named local price-index input."""
from math import prod,fsum
from fractions import Fraction as F

def calculate(months,spec):
    n=len(months);t=n-1
    if n<spec['minimum_count']:return {'status':'INSUFFICIENT_MONTH_COUNT','raw':None,'required_count':spec['minimum_count'],'actual_count':n}
    if spec['kind']=='RET_RI_RATIO':
        i,j=spec['i'],spec['j'];required=list(range(t-j+1,t-i+1))
        bad=[months[k]['month'] for k in required if months[k]['ret'] is None]
        if months[t-i]['ret']is None:bad.append(months[t-i]['month'])
        if bad:return {'status':'MISSING_REQUIRED_MONTHLY_RETURN','raw':None,'bad_months':sorted(set(bad))}
        value=prod(1+months[k]['ret'] for k in required)-1
        return {'status':'VALID','raw':value,'return_months':[months[k]['month']for k in required],'price_endpoint_months':[months[t-j]['month'],months[t-i]['month']]}
    annual=[t-k for k in spec['annual_lags']];all_idx=[t-k for k in spec['all_lags']]
    needed=annual if spec['part']=='an' else all_idx
    bad=[months[k]['month']for k in needed if months[k]['ret']is None]
    if bad:return {'status':'MISSING_REQUIRED_MONTHLY_RETURN','raw':None,'bad_months':sorted(set(bad))}
    ann=fsum(months[k]['ret']for k in annual)
    value=ann/len(annual) if spec['part']=='an' else (fsum(months[k]['ret']for k in all_idx)-ann)/(len(all_idx)-len(annual))
    return {'status':'VALID','raw':value,'return_months':[months[k]['month']for k in needed],'fixed_denominator':len(annual)if spec['part']=='an'else len(all_idx)-len(annual)}

def independent_answer(months,spec):
    # Independent endpoint-ratio exact arithmetic for RI; direct disjoint nonannual
    # exact sum for seasons, instead of producer subtraction of two floating sums.
    n=len(months);t=n-1
    if n<spec['minimum_count']:return None
    if spec['kind']=='RET_RI_RATIO':
        i,j=spec['i'],spec['j']
        if any(months[k]['ret']is None for k in range(t-j+1,t-i+1)) or months[t-i]['ret']is None:return None
        a,b=months[t-i]['price'],months[t-j]['price']
        if a is None or b is None or b<=0:return None
        return F.from_float(a)/F.from_float(b)-1
    annual=set(spec['annual_lags']);all_lags=spec['all_lags'];needed=sorted(annual) if spec['part']=='an'else all_lags
    if any(months[t-lag]['ret']is None for lag in needed):return None
    used=sorted(annual) if spec['part']=='an'else[k for k in all_lags if k not in annual]
    return sum((F.from_float(months[t-lag]['ret'])for lag in used),F(0))/len(used)

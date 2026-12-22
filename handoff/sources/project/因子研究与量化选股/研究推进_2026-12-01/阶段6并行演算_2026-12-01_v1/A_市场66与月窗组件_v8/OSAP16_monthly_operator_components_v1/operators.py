from fractions import Fraction as F
from math import fsum,prod

def selected(months,spec):
    out=[];t=len(months)-1
    for lag in spec['lags']:
        k=t-lag
        if k<0:out.append((lag,None,'STRUCTURAL_PROJECT_BOUNDARY'))
        else:
            r=months[k];state=r.get('operator_state','VALID'if r['ret']is not None else'UNKNOWN_RETURN')
            out.append((lag,r['ret'],state))
    return out

def calculate(months,spec):
    values=selected(months,spec)
    if any(s=='UNKNOWN_RETURN'for lag,v,s in values):return {'status':'UNKNOWN_RETURN_INPUT_HOLD','raw':None,'selected':values}
    effective=[0. if s=='PROVED_SOURCE_NULL'else v for lag,v,s in values]
    valid=[v for v in effective if v is not None]
    if spec['MR_all_original_missing_guard'] and all(s!='VALID'for lag,v,s in values):return {'status':'ALL_ORIGINAL_LAGS_MISSING','raw':None,'selected':values}
    if spec['kind']=='COMPOUND':
        raw=prod(1+v for v in effective)-1 if len(valid)==len(effective)else None
    elif spec['kind']=='SINGLE':raw=effective[0]
    else:raw=fsum(valid)/len(valid)if valid else None
    return {'status':'VALID'if raw is not None else'MISSING_REQUIRED_LAGS'if spec['kind']!='MEAN_SKIP_STRUCTURAL_MISSING'else'ALL_LAGS_STRUCTURALLY_MISSING','raw':raw,'selected':values,'effective_nonmissing_count':len(valid)}

def independent_exact(months,spec):
    t=len(months)-1;values=[];original_valid=0
    for lag in spec['lags']:
        r=months[t-lag]if t>=lag else None
        if r is None:values.append(None);continue
        state=r.get('operator_state','VALID'if r['ret']is not None else'UNKNOWN_RETURN')
        if state=='UNKNOWN_RETURN':return None
        if state=='PROVED_SOURCE_NULL':values.append(F(0))
        elif state=='STRUCTURAL_PROJECT_BOUNDARY':values.append(None)
        else:values.append(F.from_float(r['ret']));original_valid+=1
    if spec['MR_all_original_missing_guard'] and not original_valid:return None
    if spec['kind']=='COMPOUND':
        if any(v is None for v in values):return None
        product=F(1)
        for v in values:product*=1+v
        return product-1
    if spec['kind']=='SINGLE':return values[0]
    valid=[v for v in values if v is not None]
    return sum(valid,F(0))/len(valid)if valid else None

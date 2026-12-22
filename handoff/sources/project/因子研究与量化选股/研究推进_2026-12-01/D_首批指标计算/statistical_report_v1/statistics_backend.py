"""Exact extracted prior HAC/Holm/interval-purge kernels; run in existing board .venv."""
import sys,json
import numpy as np
import pandas as pd

def purge_before(labels, next_entry_at):
    """Only earlier training candidates may be supplied; remove crossing intervals."""
    boundary = pd.Timestamp(next_entry_at)
    if boundary.tzinfo is None:
        raise ValueError('boundary must be timezone-aware')
    return labels.loc[labels['expected_exit_at'].lt(boundary)].copy()

def summarize_hac(values, expected_periods, *, lag, minimum_periods, horizon_months=1):
    """OLS/HAC backend in existing board .venv; never compress missing metric dates."""
    if values.index.has_duplicates or type(lag) is not int or lag < 0:
        raise ValueError('invalid series index or HAC lag')
    if type(horizon_months) is not int or horizon_months < 1 or lag < horizon_months-1:
        raise ValueError('HAC lag must cover at least horizon months minus one')
    if (type(minimum_periods) is not int or minimum_periods < 2 or not len(expected_periods)
            or len(set(expected_periods)) != len(expected_periods) or list(expected_periods) != sorted(expected_periods)):
        raise ValueError('expected calendar periods must be unique, ordered and explicit')
    aligned = values.reindex(expected_periods)
    if aligned.isna().any() or not np.isfinite(aligned).all():
        return {'status':'WAIT_missing_metric_periods', 'mean':None, 'standard_error':None}
    if len(aligned) < minimum_periods or lag >= len(aligned)-1:
        return {'status':'insufficient_periods', 'mean':None, 'standard_error':None}
    import statsmodels.api as sm
    fit = sm.OLS(aligned.to_numpy(float), np.ones((len(aligned), 1))).fit(cov_type='HAC', cov_kwds={'maxlags':lag})
    low, high = fit.conf_int(alpha=.05)[0]
    return {'status':'computed', 'n':len(aligned), 'mean':float(fit.params[0]),
            'standard_error':float(fit.bse[0]), 'p_value':float(fit.pvalues[0]), 't_stat':float(fit.tvalues[0]), 'ci_low':float(low), 'ci_high':float(high), 'lag':lag}

def holm_family(results, expected_test_ids):
    """Correct one predeclared family only; missing tests never shrink the family."""
    if not expected_test_ids or len(set(expected_test_ids)) != len(expected_test_ids):
        raise ValueError('duplicate planned hypothesis identifier')
    if set(results) != set(expected_test_ids):
        raise ValueError('observed tests do not match predeclared family')
    if any(value is None or not np.isfinite(value) for value in results.values()):
        return {'status':'WAIT_undefined_family_member','adjusted_p':None}
    if any(not 0 <= value <= 1 for value in results.values()):
        raise ValueError('invalid p value')
    from statsmodels.stats.multitest import multipletests
    ordered=[results[key] for key in expected_test_ids]
    adjusted=multipletests(ordered,method='holm')[1]
    return {'status':'computed','adjusted_p':dict(zip(expected_test_ids,map(float,adjusted)))}

def clean(x):
    if isinstance(x,dict):return {k:clean(v) for k,v in x.items()}
    if isinstance(x,list):return [clean(v) for v in x]
    if isinstance(x,np.generic):x=x.item()
    if isinstance(x,float) and not np.isfinite(x):return None
    return x

def process(request):
    results={}
    for job in request['jobs']:
        values=pd.Series(job['values'],dtype=float)
        results[job['id']]=summarize_hac(values,job['expected'],lag=job['lag'],minimum_periods=job['minimum_periods'],horizon_months=job['horizon_months'])
    families={}
    for family in request.get('families',[]):
        pvalues={test:results[job].get('p_value') if results[job]['status']=='computed' else None for test,job in family['jobs'].items()}
        families[family['id']]={'pvalues':pvalues,**holm_family(pvalues,family['test_ids'])}
    return clean({'results':results,'families':families})

if __name__=='__main__':
    print(json.dumps(process(json.load(sys.stdin)),ensure_ascii=False,allow_nan=False))

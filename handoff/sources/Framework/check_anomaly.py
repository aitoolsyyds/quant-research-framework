from unittest.mock import patch
from copy import deepcopy
import anomaly_review as a,receipt as r,read_guard
cache={}
real=a.validate
def inspect(rows,*args):
    base=real(rows,*args)
    for case in ('missing','duplicate','swap','volume','assume_zero','tradeable','correction','eligibility','current','ticker','day','filing','class','finra'):
        sample=deepcopy(rows)
        x=sample[0]
        z=next(v for v in sample if v['flag']=='zero')
        if case=='missing':sample.pop()
        if case=='duplicate':sample[-1]=x
        if case=='swap':x['permanent_vendor_key_sha256'],z['permanent_vendor_key_sha256']=z['permanent_vendor_key_sha256'],x['permanent_vendor_key_sha256']
        if case=='volume':x['original_volume_hash']=z['original_volume_hash']
        if case=='assume_zero':z['independent_tape_volume']=0
        if case=='tradeable':z['tradeability']=False
        if case=='correction':x['correction']=1
        if case=='eligibility':x['qualified_for_use']=True
        if case=='current':x['signal_available_at']=x['day']
        if case=='ticker':x['symbol_sha256']=z['symbol_sha256']
        if case=='day':next(v for v in sample if v['same_day_public_time_unproven'])['same_day_public_time_unproven']=False
        if case=='filing':x['prior_filing']=z['prior_filing']
        if case=='class':next(v for v in sample if v['securities_for_cik']>1)['common_class']='wrong'
        if case=='finra':x['finra_line_sha256']=None
        try:real(sample,*args)
        except ValueError:print(case,'rejected')
        else:raise AssertionError(case)
    return base
with patch.object(a,'validate',inspect):result=a.audit(cache)
raw=r.raw_file
for case in ('first','last','rights','parent','payload'):
    hits=[]
    def alter(root,path,*args):
        data=raw(root,path,*args)
        suffix=dict(first='anomaly_v1/current.json',last='anomaly_v1/current.json',parent='personal/current.json',
                    rights='entitlement-personal.json',payload='checks.json')[case]
        if path.endswith(suffix):
            hits.append(path)
            if len(hits)==(2 if case=='last' else 1):return data+b' '
        return data
    with patch.object(r,'raw_file',alter):
        try:a.audit(cache)
        except ValueError:assert hits;print(case,'rejected')
        else:raise AssertionError(case)
assert result==a.audit(cache)
print('19 negatives, two lines restored. No market volume imputation.')

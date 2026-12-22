from copy import deepcopy
from pathlib import Path
import json
from collect import check_row,monthlag,stamp
H=Path(__file__).resolve().parent
signal='2010-02-01T21:00:01+00:00';native=1004;T='2010-01'
own=dict(native=native,month=T,pre_filter_decision='PASS',factor_state_candidate='PENDING_REFERENCE',signal_available_at=signal)
ev=[dict(native=native,target_month=T,lag=j,lag_month=monthlag(T,j),target_signal_at=signal,status='PRESENT_PREFILTER_PASS',latest_required_at='2010-01-04T21:00:00+00:00',dependencies=[],return_value_evaluated=False,final_factor_certified=False,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,formal_credit=0,actual_available_at=None,actual_published_at=None)for j in range(1,6)]
r=dict(native=native,month=T,state_candidate='PENDING_REFERENCE_AND_RETURN_POLICY',value=None,source_id='OSAP:2026.10:FirmAgeMom',final_factor_certified=False,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,actual_available_at=None,actual_published_at=None,return_policy_adopted=False,signal_available_at=signal,all_five_lag_diagnostics=ev)
w=dict(native=native,month=T,state_candidate=r['state_candidate'],lag_statuses=['PRESENT_PREFILTER_PASS']*5)
b=dict(own=own,rows=[[dict(permaticker=native,month=monthlag(T,j))]for j in range(1,6)])
assert check_row(r,w,b)==(native,T)
checks=1
for field,value in [('qcut_calls',1),('momentum_calls',1),('return_zero_fill_calls',1),('final_factor_certified',True),('value',1),('return_policy_adopted',True)]:
 bad=deepcopy(r);bad[field]=value
 try:check_row(bad,w,b)
 except AssertionError:checks+=1
 else:raise AssertionError(field)
bad=deepcopy(r);bad['all_five_lag_diagnostics'][0]['lag_month']='2009-11'
try:check_row(bad,w,b)
except AssertionError:checks+=1
else:raise AssertionError('calendar compression accepted')
assert stamp('2010-01-01T00:00:00')is None and monthlag('2010-01',5)=='2009-08';checks+=1
with (H/'TEST_RESULT.json').open('x')as f:json.dump(dict(status='9_ARTIFICIAL_COLLECTION_ASSERTION_CASES_PASSED',checks=checks,real_collection_started=False,real_market_payload_opens=0,formal_credit=0),f,indent=2)
print(checks,'artificial collector checks passed')

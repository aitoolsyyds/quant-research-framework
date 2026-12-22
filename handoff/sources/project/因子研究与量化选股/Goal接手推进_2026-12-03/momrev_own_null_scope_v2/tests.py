from copy import deepcopy
import kernel,oracle
T='2009-12-01T21:00:00+00:00'
def observed():return dict(observation='OBSERVED',event_ready_at=T,row=dict(last_price_is_calendar_final_session=True,endpoint_field_issue_mask=0,last_observed_closeadj=10.,assumed_available_at=T,monthly_price_index_return_last_observed=None))
def bundle():return dict(complete_prefix_proven=True,points=[observed()for _ in range(31)])
base=bundle();checks=0
for fn in [kernel.produce,oracle.expected]:
 assert fn(base)['state_candidate']=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH';checks+=1
 for field,value in [('last_price_is_calendar_final_session',False),('endpoint_field_issue_mask',800),('last_observed_closeadj',None),('last_observed_closeadj',0.),('last_observed_closeadj',-1.),('last_observed_closeadj',float('nan'))]:
  b=bundle();b['points'][0]['row'][field]=value
  assert fn(b)['state_candidate']=='SOURCE_NULL';checks+=1
 for i in [0,5,6,30]:
  b=bundle();b['points'][i]=dict(observation='CONFIRMED_ABSENT',event_ready_at=T,row=None)
  assert fn(b)['state_candidate']=='SOURCE_NULL';checks+=1
 b=bundle();b['points'][0]['row']['assumed_available_at']=None
 assert fn(b)['state_candidate']=='HELD';checks+=1
 b['points'][30]['row']['last_observed_closeadj']=None
 assert fn(b)['state_candidate']=='SOURCE_NULL'and fn(b)['witness_lag']==37;checks+=1
 # Frozen source only records observed clock mismatch for good endpoints.
 b=bundle();b['points'][0]['row'].update(last_price_is_calendar_final_session=False,assumed_available_at=None)
 assert fn(b)['state_candidate']=='SOURCE_NULL';checks+=1
 b=bundle();b['points'][0]['row']['assumed_available_at']='2099-01-01T00:00:00+00:00'
 assert fn(b)['state_candidate']=='HELD';checks+=1
 b=bundle();b['points'][0]['observation']='UNKNOWN'
 assert fn(b)['state_candidate']=='HELD';checks+=1
 b=bundle();b['points'][0]['row']['endpoint_field_issue_mask']=None
 assert fn(b)['state_candidate']=='HELD';checks+=1
 b=bundle();b['points'][0]['row']['closeadj_nonfinite_wire']='nan';b['points'][0]['row']['last_observed_closeadj']=None
 assert fn(b)['state_candidate']=='SOURCE_NULL';checks+=1
 try:fn(dict(base,complete_prefix_proven=False))
 except AssertionError:checks+=1
 else:raise AssertionError('PREFIX_UNKNOWN_NOT_ABSENCE')
for i in range(31):
 b=bundle();b['points'][i]['row']['assumed_available_at']=None;b['points'][(i+1)%31]['row']['last_observed_closeadj']=0.
 assert kernel.produce(b)==oracle.expected(b);checks+=1
kernel.GOOD=lambda _:False
assert oracle.expected(base)['state_candidate']=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH';checks+=1
print('PASS',checks,'artificial strict-chain/null/unknown/source-clock/independence cases')

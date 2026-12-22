import kernel,oracle
base=dict(month='2010-01',complete_prefix_proven=True,present_required_months=[kernel.lagmonth('2010-01',j)for j in kernel.LAGS],target_observed=False,return_value=None)
assert len(kernel.LAGS)==31 and kernel.LAGS==(1,2,3,4,5,6,*range(13,38))
for fn in [kernel.produce,oracle.expected]:
 assert fn(base)['state_candidate']=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH' # target absent and present-returnNULL insufficient
 for j in [1,6,13,36,37]:
  b=dict(base,present_required_months=[m for m in base['present_required_months']if m!=kernel.lagmonth('2010-01',j)])
  assert fn(b)==dict(state_candidate='SOURCE_NULL',reason='KNOWN_ABSENT_REQUIRED_STRICT_PRICE_INDEX_MONTH',witness_lag=j)
 # Lag7..12 and target0 are not required strict-index points.
 for j in [0,7,12,38]:
  b=dict(base,present_required_months=[m for m in base['present_required_months']if m!=kernel.lagmonth('2010-01',j)])
  assert fn(b)['state_candidate']=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH'
 try:fn(dict(base,complete_prefix_proven=False))
 except AssertionError:pass
 else:raise AssertionError('UNKNOWN_CENSUS_CALLED_MISSING')
kernel.produce=lambda _:dict(state_candidate='WRONG')
assert oracle.expected(base)['state_candidate']=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH'
print('PASS missing required-calendar levels vs target absence/present returnNULL, strict windows, incomplete-prefix rejection, independent expected')

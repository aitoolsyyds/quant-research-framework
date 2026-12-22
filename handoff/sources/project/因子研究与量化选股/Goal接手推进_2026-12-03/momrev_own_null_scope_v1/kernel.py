"""Only a sufficient own missing-index-chain witness. Never qcut/return arithmetic."""
LAGS=tuple(range(1,7))+tuple(range(13,38))
def lagmonth(month,j):
 y,m=map(int,month.split('-'));y,m=divmod(y*12+m-1-j,12);return f'{y:04d}-{m+1:02d}'
def produce(bundle):
 assert bundle['complete_prefix_proven']is True
 present=set(bundle['present_required_months'])
 for lag in LAGS:
  if lagmonth(bundle['month'],lag)not in present:
   return dict(state_candidate='SOURCE_NULL',reason='KNOWN_ABSENT_REQUIRED_STRICT_PRICE_INDEX_MONTH',witness_lag=lag)
 return dict(state_candidate='PENDING_REFERENCE_AND_NUMERICAL_BRANCH',reason='NO_SUFFICIENT_OWN_ABSENCE_WITNESS_NOT_A_FACTOR_PASS',witness_lag=None)

"""Independent source strict-chain truth table; never imports kernel/production."""
def expected(bundle):
 assert bundle['complete_prefix_proven']is True
 year,month=map(int,bundle['month'].split('-'));current=year*12+month-1
 observed=set()
 for text in bundle['present_required_months']:
  y,m=map(int,text.split('-'));observed.add(y*12+m-1)
 # Six index levels telescope five returns;25 levels telescope24 returns.
 short={current-i for i in [1,2,3,4,5,6]}
 long=set(range(current-37,current-12))
 missing=(short|long)-observed
 if missing:
  witness=min(current-i for i in missing)
  return dict(state_candidate='SOURCE_NULL',reason='KNOWN_ABSENT_REQUIRED_STRICT_PRICE_INDEX_MONTH',witness_lag=witness)
 return dict(state_candidate='PENDING_REFERENCE_AND_NUMERICAL_BRANCH',reason='NO_SUFFICIENT_OWN_ABSENCE_WITNESS_NOT_A_FACTOR_PASS',witness_lag=None)

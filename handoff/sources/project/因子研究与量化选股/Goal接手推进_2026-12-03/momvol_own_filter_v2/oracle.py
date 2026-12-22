"""Independent direct integer law; no production gate/C47/qcut imports."""
from datetime import datetime,date

def expected(lower,first_date,month,*,current_observed,prefix_verified,known_at,cutoff,upper_coverage_verified):
 def clock(x):
  try:d=datetime.fromisoformat(x) if isinstance(x,str) else x
  except (ValueError,TypeError):return None
  return d if isinstance(d,datetime) and d.utcoffset() is not None else None
 at,cut=clock(known_at),clock(cutoff)
 if not prefix_verified or not current_observed or type(lower)is not int or lower<1 or at is None or cut is None or at>cut:return 'HELD'
 upper=None
 if upper_coverage_verified and first_date is not None:
  d=date.fromisoformat(first_date);y,m=map(int,month.split('-'));upper=max(0,12*(y-d.year)+m-d.month+1)
 if upper is not None and lower>upper:return 'HELD'
 if lower>=24:return 'PENDING_REFERENCE'
 if upper is not None and upper<=23:return 'SOURCE_NULL'
 return 'HELD'

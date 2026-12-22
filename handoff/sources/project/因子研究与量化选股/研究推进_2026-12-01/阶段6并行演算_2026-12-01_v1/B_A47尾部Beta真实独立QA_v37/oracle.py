"""Independent QA arithmetic only. Never imports D28/D39/N.beta_window kernels."""
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
import math
DAILY={0:'VALID_PRICEINDEX_RETURN',1:'FIRST_OBSERVATION_OR_NO_PREVIOUS_CLASS_ROW',2:'NOT_CONSECUTIVE_XNAS_SESSION',3:'CURRENT_CLOSEADJ_QUALITY',4:'PREVIOUS_CLOSEADJ_QUALITY',5:'ASSUMED_CLOCK_NOT_READY',6:'INVALID_PRICEINDEX_ENDPOINT',7:'NON_XNAS_DATE'}
MONTHLY={0:'VALID_CONSECUTIVE_MONTH_LAST_OBSERVED_PRICEINDEX_RETURN',1:'NO_PREVIOUS_OBSERVED_CLASS_MONTH',2:'CALENDAR_MONTH_GAP',3:'CURRENT_ENDPOINT_QUALITY',4:'PREVIOUS_ENDPOINT_QUALITY',5:'ENDPOINT_TIME_NOT_READY',6:'INVALID_ENDPOINT'}
def classify(value,status,mask,at,reference,daily=False):
 codes=DAILY if daily else MONTHLY
 if type(status)is not int or status not in codes:return'HELD','UNKNOWN_RETURN_ENUM'
 if status!=0:return('KNOWN_EXCLUDED',codes[status])if value is None else('HELD','REJECTED_ENUM_HAS_NON_NULL_VALUE')
 if value is None or not math.isfinite(float(value)):return'HELD','VALID_ENUM_MISSING_OR_NONFINITE'
 if type(mask)is not int or mask<0:return'HELD','UNKNOWN_FIELD_MASK'
 if mask&800:return'HELD','VALID_ENUM_CLOSEADJ_QUALITY_CONTRADICTION'
 if value< -1:return'HELD','POSITIVE_ENDPOINT_RETURN_CONTRADICTION'
 if at is None or at.tzinfo is None:return'HELD','UNKNOWN_ASSUMED_CLOCK'
 if at>reference:return'KNOWN_EXCLUDED','NOT_YET_AT_REFERENCE_CLOCK'
 return'VALID',codes[0]

def centered_ols(window):
 last=window[-120:]
 if any(x['xs']=='HELD'or x['ys']=='HELD'for x in last):return dict(status='HELD_REQUIRED_OBSERVED_WINDOW_INPUT',value=None,pairs=None,window=len(last))
 pairs=[(F.from_float(float(r['x'])),F.from_float(float(r['y'])))for r in last if r['xs']==r['ys']=='VALID'];n=len(pairs)
 if n<72:return dict(status='NATIVE_LT72_VALID_PAIRS',value=None,pairs=n,window=len(last))
 mx=sum((x for x,y in pairs),F())/n;my=sum((y for x,y in pairs),F())/n;sxx=sum(((x-mx)**2 for x,y in pairs),F())
 if sxx==0:return dict(status='HELD_SINGULAR_SOURCE_PLUGIN_SEMANTICS',value=None,pairs=n,window=len(last))
 slope=sum(((x-mx)*(y-my)for x,y in pairs),F())/sxx;intercept=my-slope*mx
 return dict(status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT',value=float(slope),intercept=float(intercept),exact_beta=str(slope),exact_intercept=str(intercept),pairs=n,window=len(last))

def tail(values,precision=120):
 vals=sorted(values);n=len(vals)
 if not n:return dict(status='NATIVE_EMPTY_AFTER_QUALITY_FILTER',value=None,cutoff=None,n=0)
 # Same declared binary64 lower-rank multiplication, independent sorted-list implementation.
 order=math.floor((n-1)*0.05);cut=vals[order];selected=[x for x in vals if x<=cut]
 if cut==0:return dict(status='HELD_SOURCE_LOG_ZERO_CUTOFF',value=None,cutoff=cut,n=len(selected),order=order)
 with localcontext()as c:
  c.prec=precision;ratios=[D.from_float(x)/D.from_float(cut)for x in selected]
  if any(x<=0 for x in ratios):return dict(status='HELD_SOURCE_NONFINITE_LOG_DOMAIN',value=None,cutoff=cut,n=len(selected),order=order)
  value=sum((x.ln()for x in ratios),D())/len(ratios)
 return dict(status='FINITE_DECIMAL_MATHEMATICAL_TAIL',value=str(value),cutoff=cut,n=len(selected),order=order)

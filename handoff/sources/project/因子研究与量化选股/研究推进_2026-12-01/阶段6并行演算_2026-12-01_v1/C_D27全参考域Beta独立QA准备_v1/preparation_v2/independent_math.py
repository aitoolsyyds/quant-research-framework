"""Independent public oracle. No production imports, filesystem IO or source reads."""
from fractions import Fraction as F
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
import math
DAILY={1:'FIRST_OBSERVATION_OR_NO_PREVIOUS_CLASS_ROW',2:'NOT_CONSECUTIVE_XNAS_SESSION',3:'CURRENT_CLOSEADJ_QUALITY',4:'PREVIOUS_CLOSEADJ_QUALITY',5:'ASSUMED_CLOCK_NOT_READY',6:'INVALID_PRICEINDEX_ENDPOINT',7:'NON_XNAS_DATE'}
MONTHLY={1:'NO_PREVIOUS_OBSERVED_CLASS_MONTH',2:'CALENDAR_MONTH_GAP',3:'CURRENT_ENDPOINT_QUALITY',4:'PREVIOUS_ENDPOINT_QUALITY',5:'ENDPOINT_TIME_NOT_READY',6:'INVALID_ENDPOINT'}
def classify(value,enum,mask,at,reference,daily=True,provenance=True):
 if reference.tzinfo is None:raise ValueError('AWARE_REFERENCE')
 if not provenance:return 'HELD','NO_ACCEPTED_V16_ENDPOINT_RULE_PROVENANCE'
 if type(enum)is not int or enum not in [0,*(DAILY if daily else MONTHLY)]:return 'HELD','UNKNOWN_RETURN_ENUM'
 if enum:
  return ('KNOWN_EXCLUDED',(DAILY if daily else MONTHLY)[enum])if value is None else('HELD','REJECTED_ENUM_HAS_NON_NULL_VALUE')
 if value is None or not math.isfinite(float(value)):return 'HELD','VALID_ENUM_MISSING_OR_NONFINITE'
 if type(mask)is not int or mask<0:return 'HELD','UNKNOWN_FIELD_MASK'
 if mask&800:return 'HELD','VALID_ENUM_CLOSEADJ_QUALITY_CONTRADICTION'
 if float(value)<-1:return 'HELD','POSITIVE_ENDPOINT_RETURN_CONTRADICTION'
 if at is None or at.tzinfo is None:return 'HELD','UNKNOWN_ASSUMED_CLOCK'
 return ('KNOWN_EXCLUDED','NOT_YET_AT_REFERENCE_CLOCK')if at>reference else('VALID','VALID_PRICEINDEX_RETURN'if daily else'VALID_CONSECUTIVE_MONTH_LAST_OBSERVED_PRICEINDEX_RETURN')
def log_bound_positive(q,terms=160):
 """Exact rational enclosure using binary range reduction and atanh series."""
 q=F(q)
 if q<=0:raise ValueError('POSITIVE_ONLY')
 k=0
 while q>=2:q/=2;k+=1
 while q<1:q*=2;k-=1
 def series(z):
  s=sum((z**(2*i+1)/F(2*i+1)for i in range(terms)),F(0))*2
  e=2*abs(z)**(2*terms+1)/(F(2*terms+1)*(1-z*z))
  return s-e,s+e
 lo,hi=series((q-1)/(q+1));a,b=series(F(1,3))
 return(lo+k*a,hi+k*b)if k>=0 else(lo+k*b,hi+k*a)
def tail(values,precision=120):
 if not values:return dict(status='NATIVE_EMPTY_AFTER_QUALITY_FILTER',value=None,cutoff=None,n=0)
 if any(type(x)is bool or not math.isfinite(float(x))for x in values):raise ValueError('FINITE_BINARY64_VALUES_ONLY')
 ordered=sorted(map(float,values));rank=math.floor(float(F(len(ordered)-1)*F.from_float(.05)));cut=ordered[rank];selected=[x for x in ordered if x<=cut]
 if cut==0:return dict(status='HELD_SOURCE_LOG_ZERO_CUTOFF',value=None,cutoff=cut,n=len(selected),rank=rank)
 if any((x<0)!=(cut<0)or x==0 for x in selected):return dict(status='HELD_SOURCE_NONFINITE_LOG_DOMAIN',value=None,cutoff=cut,n=len(selected),rank=rank)
 with localcontext()as ctx:
  ctx.prec=precision;ctx.rounding=ROUND_HALF_EVEN
  # Different algebra from producer's rounded ratio then logarithm.
  logs=[Decimal.from_float(abs(x)).ln()for x in selected]
  value=sum(logs,Decimal(0))/len(logs)-Decimal.from_float(abs(cut)).ln()
 return dict(status='FINITE_DECIMAL_MATHEMATICAL_TAIL',value=value,cutoff=cut,n=len(selected),rank=rank)
def beta(rows):
 """Input ordered observed month positions; x/y states already explicit."""
 w=rows[-120:]
 if any(r['xs']=='HELD'or r['ys']=='HELD'for r in w):return dict(status='HELD_REQUIRED_OBSERVED_WINDOW_INPUT',observed=len(w),pairs=None,value=None)
 pairs=[(F.from_float(float(r['x'])),F.from_float(float(r['y'])))for r in w if r['xs']=='VALID'and r['ys']=='VALID']
 n=len(pairs)
 if n<72:return dict(status='NATIVE_LT72_VALID_PAIRS',observed=len(w),pairs=n,value=None)
 mx=sum(x for x,y in pairs)/n;my=sum(y for x,y in pairs)/n;den=sum((x-mx)**2 for x,y in pairs)
 if den==0:return dict(status='HELD_SINGULAR_SOURCE_PLUGIN_SEMANTICS',observed=len(w),pairs=n,value=None)
 slope=sum((x-mx)*(y-my)for x,y in pairs)/den;intercept=my-slope*mx
 return dict(status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT',observed=len(w),pairs=n,value=float(slope),exact=slope,intercept=intercept)

def certified_tail(values,precision=120):
 """Interval from correctly-rounded Decimal.ln; exact Fraction accumulation.

 Decimal.ln uses ROUND_HALF_EVEN independently of caller rounding. Each
 nonzero rounded logarithm gets half an ulp enclosure. This bounds all terms,
 not a spot-check and not an inference from two-precision agreement.
 """
 z=tail(values,precision)
 if z['value']is None:return z
 cut=z['cutoff'];selected=[float(x)for x in values if float(x)<=cut]
 if all(x==cut for x in selected):
  z.update(value=Decimal(0),enclosure_lower=F(0),enclosure_upper=F(0),binary64_certified=True,certified_binary64=0.0,analytic_identity='all selected r/cutoff exactly1, log1=0')
  return z
 def power10(e):return F(10**e)if e>=0 else F(1,10**(-e))
 def loginterval(x):
  if x==1:return F(0),F(0)
  with localcontext()as ctx:
   ctx.prec=precision;ctx.rounding=ROUND_HALF_EVEN;l=Decimal.from_float(abs(x)).ln()
  e=power10(l.adjusted()-precision+1)/2;return F(l)-e,F(l)+e
 bounds=[loginterval(x)for x in selected];a,b=loginterval(cut)
 lower=sum(x for x,y in bounds)/len(bounds)-b;upper=sum(y for x,y in bounds)/len(bounds)-a
 z.update(enclosure_lower=lower,enclosure_upper=upper,binary64_certified=float(lower)==float(upper),certified_binary64=float(lower)if float(lower)==float(upper)else None)
 return z

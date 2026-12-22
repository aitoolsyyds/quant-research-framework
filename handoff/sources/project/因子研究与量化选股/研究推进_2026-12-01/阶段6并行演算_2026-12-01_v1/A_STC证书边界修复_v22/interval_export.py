"""Pure endpoint-relative interval-to-binary64 certificate. No state/market reader.
Same v19 mathematical principle, reusable across interval exporters.
"""
from fractions import Fraction as F
from math import isfinite
VERSION='REFERENCE_RELATIVE_ENDPOINT_BINARY64_EXPORT_V1'
ATOL=F(1,10**12);RTOL=F(1,10**10)
def certify_interval(lo,hi):
 if isinstance(lo,bool)or isinstance(hi,bool):raise ValueError('BOOL_NOT_RATIONAL_ENDPOINT')
 lo,hi=F(lo),F(hi)
 if lo>hi:raise ValueError('INVALID_ENCLOSURE')
 midpoint=(lo+hi)/2
 try:value=float(midpoint)
 except OverflowError:return dict(status='OUTPUT_OUTSIDE_FLOAT_RANGE',raw=None)
 if not isfinite(value):return dict(status='OUTPUT_OUTSIDE_FLOAT_RANGE',raw=None)
 v=F.from_float(value);errors=[abs(v-lo),abs(v-hi)];tolerances=[ATOL+RTOL*abs(x)for x in [lo,hi]];ok=all(e<=t for e,t in zip(errors,tolerances))
 return dict(status='CERTIFIED'if ok else'ERROR_BOUND_EXCEEDS_FIXED_TOL',raw=value if ok else None,midpoint_diagnostic=value,max_abs_error_bound=str(max(errors)),endpoint_absolute_errors=list(map(str,errors)),endpoint_tolerance_bounds=list(map(str,tolerances)),endpoint_checks=[e<=t for e,t in zip(errors,tolerances)],atol=str(ATOL),rtol=str(RTOL),certificate_version=VERSION)

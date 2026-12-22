"""Replacement export wrapper only. STC recurrence and its certified boxes unchanged."""
from interval_export import certify_interval,VERSION
ENGINEERING_VERSION='STC_EXPORT256_REFERENCE_RELATIVE_ENDPOINT_PATCH_V22'
def endpoint(z):
 if z['state']!='CERTIFIED':return None,'HOLD_UNCERTIFIED_RANGE',dict(certificate_status=z['state'],failed_output_ordinal=z.get('failed_output_ordinal'),unresolved_range=z.get('unresolved_range'))
 if not z['outputs']:raise ValueError('EMPTY_CERTIFIED_OUTPUTS')
 box=z['outputs'][-1]
 if box.bits!=256:raise ValueError('EXACT_ACCEPTED_256BIT_PROFILE_REQUIRED')
 lo,hi=box.fractions();proof=certify_interval(lo,hi)
 if proof['status']!='CERTIFIED':return None,'HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND',dict(certificate_status='FLOAT_EXPORT_BOUND_NOT_PROVED',enclosure=box.record(),export_certificate=proof,engineering_version=ENGINEERING_VERSION)
 return proof['raw'],'CERTIFIED_RATIONAL_TARGET',dict(certificate_status='CERTIFIED_RATIONAL_TARGET',enclosure=box.record(),max_abs_error_bound=proof['max_abs_error_bound'],endpoint_tolerance_bounds=proof['endpoint_tolerance_bounds'],export_certificate=proof,first_range_branches=z['first_branches'],second_range_certificates=z['certificates'],history_outputs=len(z['outputs']),engineering_version=ENGINEERING_VERSION)

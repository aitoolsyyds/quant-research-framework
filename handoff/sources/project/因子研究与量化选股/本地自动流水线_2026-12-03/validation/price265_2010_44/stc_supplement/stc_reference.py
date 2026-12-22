"""Independent STC arithmetic. No production imports, I/O or clock inference."""
from collections import deque
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import sha256
import json
import math
import struct

SCALE = 2**256
DECIMAL_PLACES = 320
DECIMAL_SCALE = 10**DECIMAL_PLACES
ZERO = (0, 0)
LOOKBACK = 67
VERSION = 'REFERENCE_RELATIVE_ENDPOINT_BINARY64_EXPORT_V1'
ENGINEERING_VERSION = 'STC_EXPORT256_REFERENCE_RELATIVE_ENDPOINT_PATCH_V22'


def digest(value):
    return sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                             separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def ceil_div(numerator, denominator):
    return -(-numerator // denominator)


def interval(numerator, denominator, scale):
    scaled = numerator * scale
    return scaled // denominator, ceil_div(scaled, denominator)


def smooth(previous, sample):
    if previous is None:
        return sample
    return (previous[0] + sample[0]) // 2, ceil_div(previous[1] + sample[1], 2)


def macd_ratios(prices):
    """Emit integer MACD numerators; adjacent implicit denominators differ by 612."""
    if len(prices) < 50:
        return
    if any(type(value) not in (float, int) or not math.isfinite(value) or value <= 0
           for value in prices):
        raise ValueError('STC_REQUIRES_ALL_VALID_POSITIVE_CLOSES')
    ratios = [value.as_integer_ratio() for value in prices]
    scale = max(den for _, den in ratios)
    values = [num * (scale // den) for num, den in ratios]
    fast_num, fast_den = sum(values[27:50]), 23
    slow_num, slow_den = sum(values[:50]), 50
    yield fast_num * slow_den - slow_num * fast_den
    for value in values[50:]:
        fast_num = 11 * fast_num + value * fast_den
        fast_den *= 12
        slow_num = 49 * slow_num + 2 * value * slow_den
        slow_den *= 51
        yield fast_num * slow_den - slow_num * fast_den


def stochastic(ring, previous, scale):
    min_lo = min(lo for lo, _ in ring)
    min_hi = min(hi for _, hi in ring)
    range_lo = max(lo for lo, _ in ring) - min_hi
    range_hi = max(hi for _, hi in ring) - min_lo
    range_box = (range_lo, range_hi)
    if range_lo > 0:
        value_lo, value_hi = ring[-1]
        lower = max(0, value_lo - min_hi) * 100 * scale // range_hi
        upper = ceil_div(max(0, value_hi - min_lo) * 100 * scale, range_lo)
        return 'POSITIVE_RANGE_CERTIFIED', (lower, min(100 * scale, upper)), range_box
    if range_hi == 0:
        return 'EXACT_ZERO_RANGE_HOLD', previous, range_box
    return 'RANGE_BRANCH_UNCERTIFIED', None, range_box


def dyadic(box):
    return {'lo': str(box[0]), 'hi': str(box[1]), 'scale_power2': 256}


def decimal_string(coefficient):
    with localcontext() as context:
        context.prec = DECIMAL_PLACES + 4
        return str(Decimal(coefficient).scaleb(-DECIMAL_PLACES))


def export_proof(box):
    ends = [Fraction(bound, SCALE) for bound in box]
    raw = float(sum(ends) / 2)
    binary = Fraction.from_float(raw)
    errors = [abs(binary - end) for end in ends]
    atol, rtol = Fraction(1, 10**12), Fraction(1, 10**10)
    bounds = [atol + rtol * abs(end) for end in ends]
    checks = [error <= bound for error, bound in zip(errors, bounds, strict=True)]
    passed = all(checks)
    return {'status': 'CERTIFIED' if passed else 'ERROR_BOUND_EXCEEDS_FIXED_TOL',
            'raw': raw if passed else None, 'midpoint_diagnostic': raw,
            'max_abs_error_bound': str(max(errors)),
            'endpoint_absolute_errors': list(map(str, errors)),
            'endpoint_tolerance_bounds': list(map(str, bounds)), 'endpoint_checks': checks,
            'atol': str(atol), 'rtol': str(rtol), 'certificate_version': VERSION}


def series(prices, needed):
    """Calculate each prefix in order and snapshot only the requested ordinals."""
    if any(type(i) is not int or not LOOKBACK <= i < len(prices) for i in needed):
        raise ValueError('STC_SAMPLE_ORDINAL_OUTSIDE_WARM_PREFIX')
    if not needed:
        return {}
    powers = [612**age for age in range(9, -1, -1)]
    macd = deque(maxlen=10)
    first_rings = [deque(maxlen=10), deque(maxlen=10)]
    scales = (SCALE, DECIMAL_SCALE)
    first = [None, None]
    output = [None, None]
    held_first = (0, 1)
    held_second = [ZERO, ZERO]
    branches, proofs, result = [], [], {}
    for ordinal, numerator in enumerate(macd_ratios(prices[:max(needed)+1]), 49):
        macd.append(numerator)
        if len(macd) < 10:
            continue
        comparable = [value * factor for value, factor in zip(macd, powers, strict=True)]
        low, high = min(comparable), max(comparable)
        if high > low:
            held_first = (100 * (comparable[-1] - low), high - low)
        branches.append('POSITIVE_EXACT_RANGE' if high > low else 'EXACT_ZERO_RANGE_HOLD')
        for i, scale in enumerate(scales):
            first[i] = smooth(first[i], interval(*held_first, scale))
            first_rings[i].append(first[i])
        if ordinal < LOOKBACK:
            continue
        branch, next_held, range_box = stochastic(first_rings[0], held_second[0], SCALE)
        if next_held is None:
            for endpoint in sorted(needed - result.keys()):
                result[endpoint] = {'state': 'HELD', 'expected': None,
                    'reason_code': 'HOLD_UNCERTIFIED_RANGE',
                    'failed_output_ordinal': ordinal, 'unresolved_range': dyadic(range_box)}
            break
        held_second[0] = next_held
        precise_branch, precise_held, _ = stochastic(first_rings[1], held_second[1], DECIMAL_SCALE)
        if precise_branch != branch:
            raise ValueError('HIGH_PRECISION_STOCHASTIC_BRANCH_CONFLICT')
        held_second[1] = precise_held
        for i in range(2):
            output[i] = smooth(output[i], held_second[i])
        proofs.append({'input_ordinal': ordinal, 'branch': branch, 'range': dyadic(range_box),
                       'held_fraction': dyadic(next_held), 'output': dyadic(output[0])})
        if ordinal not in needed:
            continue
        coarse, precise = output
        if not (coarse[0] * DECIMAL_SCALE <= precise[0] * SCALE <= precise[1] * SCALE
                <= coarse[1] * DECIMAL_SCALE):
            raise ValueError('HIGH_PRECISION_BOUND_NOT_INSIDE_256_BIT_CERTIFICATE')
        proof = export_proof(coarse)
        passed = proof['status'] == 'CERTIFIED'
        result[ordinal] = {
            'state': 'FINITE' if passed else 'HELD', 'expected': proof['raw'],
            'reason_code': None if passed else 'HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND',
            'ordinal': ordinal, 'enclosure': dyadic(coarse),
            'decimal_outward': {'lo': decimal_string(precise[0]), 'hi': decimal_string(precise[1]),
                                'fractional_places': DECIMAL_PLACES},
            'export_certificate': proof, 'history_outputs': len(proofs),
            'first_range_branches_sha256': digest(branches),
            'second_range_certificates_sha256': digest(proofs),
            'final_second_range_certificate': proofs[-1],
        }
    if set(result) != needed:
        raise ValueError('STC_MISSING_REQUESTED_ORDINAL')
    return result


def check_result_certificate(expected, row):
    """Validate the emitted key and numeric proof. Caller also checks inputs/clocks/leaf order."""
    key = [row['period_id'], row['security_id'], row['source_id'], row['component_id']]
    if key != expected['key'] or row['status'] != expected['state']:
        raise ValueError('STC_KEY_OR_STATE')
    raw = row['raw']
    if expected['state'] == 'SOURCE_NULL':
        if raw is not None or expected['reason_code'] not in row['reason_codes']:
            raise ValueError('STC_REQUIRED_NULL_REASON')
        return
    cert = row['certificate']
    if expected['state'] == 'HELD':
        if raw is not None or expected['reason_code'] not in row['reason_codes']:
            raise ValueError('STC_REQUIRED_HELD_REASON')
        if 'failed_output_ordinal' in expected:
            if (cert.get('certificate_status') != 'RANGE_BRANCH_UNCERTIFIED'
                    or cert.get('failed_output_ordinal') != expected['failed_output_ordinal']
                    or cert.get('unresolved_range') != expected['unresolved_range']):
                raise ValueError('STC_UNRESOLVED_RANGE_PROOF')
            return
        if expected['reason_code'] != 'HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND':
            return
    elif type(raw) is not float or struct.pack('>d', raw) != struct.pack('>d', expected['expected']):
        raise ValueError('STC_BINARY64_BITS')
    status = ('CERTIFIED_RATIONAL_TARGET' if expected['state'] == 'FINITE'
              else 'FLOAT_EXPORT_BOUND_NOT_PROVED')
    if (cert.get('certificate_status') != status
            or cert.get('engineering_version') != ENGINEERING_VERSION
            or cert.get('enclosure') != expected['enclosure']
            or cert.get('export_certificate') != expected['export_certificate']):
        raise ValueError('STC_ENDPOINT_CERTIFICATE')
    coarse = tuple(Fraction(int(cert['enclosure'][side]), SCALE) for side in ('lo', 'hi'))
    precise = tuple(Fraction(Decimal(expected['decimal_outward'][side])) for side in ('lo', 'hi'))
    if not coarse[0] <= precise[0] <= precise[1] <= coarse[1]:
        raise ValueError('STC_ACTUAL_ENCLOSURE_OMITS_INDEPENDENT_DECIMAL')
    if expected['state'] == 'FINITE':
        proof = cert['export_certificate']
        if (proof['status'] != 'CERTIFIED'
                or struct.pack('>d', proof['raw']) != struct.pack('>d', raw)
                or cert.get('max_abs_error_bound') != proof['max_abs_error_bound']
                or cert.get('endpoint_tolerance_bounds') != proof['endpoint_tolerance_bounds']
                or cert.get('history_outputs') != expected['history_outputs']
                or digest(cert['first_range_branches']) != expected['first_range_branches_sha256']
                or digest(cert['second_range_certificates']) != expected['second_range_certificates_sha256']):
            raise ValueError('STC_BRANCH_HISTORY_OR_ENDPOINT_PROOF')
    binding = dict(certificate=cert, source_seed_identity_sha256=row['seed_identity_sha256'],
                   candidate_scope_sha256=row['candidate_scope_sha256'],
                   key=(row['period_id'], row['source_id'], row['component_id']),
                   signal_at=row['signal_available_at'])
    if row['certificate_binding_sha256'] != digest(binding):
        raise ValueError('STC_CERTIFICATE_BINDING')

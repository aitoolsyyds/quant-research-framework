"""Independent public math only. No producer math import and no payload I/O.

Exact pairwise covariance identity reuses the accepted C23 reference.
Real financial selection and quality reconstruction remain a separate phase.
"""
from decimal import Decimal, localcontext, ROUND_HALF_EVEN
from fractions import Fraction
import importlib.util
from pathlib import Path
import re

REFERENCE = Path(__file__).resolve().parent.parent / 'C_V23数值政策与年度排序公开复核_v1/pairwise_reference.py'
spec = importlib.util.spec_from_file_location('C23_PAIRWISE', REFERENCE)
pairwise = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pairwise)


def ordinal_ratios(values):
    """sid -> (positive exact current, lag); rank ties by numeric native ID."""
    valid = []
    for sid, (current, previous) in values.items():
        if not re.fullmatch(r'SHARADAR:[0-9]+', sid):
            raise ValueError('native key')
        if current is not None and previous is not None and current > 0 and previous > 0:
            valid.append((Fraction(current) / Fraction(previous), int(sid.split(':')[1]), sid))
    ordered = sorted(valid, key=lambda r: (-r[0], r[1]))
    return {sid: {'rank': i, 'ratio': ratio} for i, (ratio, _, sid) in enumerate(ordered, 1)}


def weighted(ranks):
    if len(ranks) != 5:
        raise ValueError('five historical ranks required')
    if any(x is None for x in ranks):
        return None
    return sum((Fraction(w * r, 15) for w, r in zip((5, 4, 3, 2, 1), ranks)), Fraction())


def transform(revenue, rnd, sales, old_sales, precision=120):
    with localcontext() as ctx:
        ctx.prec = precision
        ctx.rounding = ROUND_HALF_EVEN
        x = None
        y = None
        if revenue is not None and rnd is not None and revenue > 0 and rnd >= 0:
            x = (Decimal(1) + Decimal(rnd) / Decimal(revenue)).ln()
        if sales is not None and old_sales is not None and sales > 0 and old_sales > 0:
            # A log-ratio instead of producer log(a)-log(b), separate expression.
            y = (Decimal(sales) / Decimal(old_sales)).ln()
        return x, y


def gamma(xs, ys, years, lag):
    """Global annual row lag, last8 positions; frequency uses separate FY segment."""
    if len(xs) != len(ys) or len(xs) != len(years) or not xs or not 1 <= lag <= 5:
        raise ValueError('annual axes/lag')
    t = len(xs) - 1
    positions = list(range(max(0, t - 7), t + 1))
    start = t
    while start and years[start] == years[start - 1] + 1:
        start -= 1
    fp = list(range(max(start, t - 7), t + 1))
    frequency = Fraction(sum(i >= lag and xs[i - lag] is not None and xs[i - lag] > 0 for i in fp), len(fp)) if len(fp) >= 6 else None
    if frequency is not None and frequency < Fraction(1, 2):
        return {'state': 'SOURCE_NULL_FREQUENCY_LT_HALF', 'slope': None, 'frequency': frequency}
    x = [xs[i - lag] if i >= lag else None for i in positions]
    result = pairwise.answer(x, [ys[i] for i in positions])
    result.update(frequency=frequency, positions=positions, frequency_positions=fp)
    return result


def scalar_terciles(values):
    """Independent scalar linear quantiles on the declared float64 ratios.

    This returns source-profile labels, not exact-rational quantiles. No gamma
    availability filtering is allowed in values. Duplicate edges are dropped.
    """
    import math
    finite = sorted(float(v) for v in values if v is not None)
    if not finite:
        return [None] * len(values)
    edges = []
    for q in (0.0, 1.0 / 3, 2.0 / 3, 1.0):
        h = (len(finite) - 1) * q
        lo, hi = math.floor(h), math.ceil(h)
        # NumPy linear interpolation changes expression above fraction .5.
        f = h - lo
        edge = finite[lo] + (finite[hi] - finite[lo]) * f if f < .5 else finite[hi] - (finite[hi] - finite[lo]) * (1 - f)
        if not edges or edge != edges[-1]:
            edges.append(edge)
    labels = []
    for value in values:
        if value is None or len(edges) < 2:
            labels.append(None)
            continue
        v = float(value)
        label = next((i for i in range(1, len(edges)) if (edges[i - 1] < v or i == 1 and edges[0] == v) and v <= edges[i]), None)
        labels.append(label)
    return labels


def main():
    import json
    checks = {}
    ranks = ordinal_ratios({'SHARADAR:10': (2, 1), 'SHARADAR:2': (4, 2), 'SHARADAR:3': (None, 1)})
    checks['native_numeric_tie'] = ranks['SHARADAR:2']['rank'] == 1 and ranks['SHARADAR:10']['rank'] == 2
    checks['weights'] = weighted([1, 2, 3, 4, 5]) == Fraction(7, 3)
    checks['missing_rank'] = weighted([1, 2, None, 4, 5]) is None
    checks['pairwise_exact'] = pairwise.answer(range(8), [3 + 2 * i for i in range(8)])['slope'] == 2
    checks['singular'] = pairwise.answer([1] * 8, range(8))['state'] == 'SINGULAR'
    checks['near_singular'] = pairwise.answer([Fraction(i, 10**9) for i in range(8)], range(8))['near_hold']
    checks['source_null_x'] = transform(1, None, 2, 1)[0] is None
    checks['zero_rnd_observed'] = transform(1, 0, 2, 1)[0] == 0
    checks['zero_denominator'] = transform(0, 1, 2, 0) == (None, None)
    checks['duplicate_edges'] = scalar_terciles([1, 1, 1]) == [None] * 3
    checks['three_bins'] = scalar_terciles([1, 2, 3, None]) == [1, 2, 3, None]
    result = {'public_checks': checks, 'passed': all(checks.values()), 'paid_payload_reads': 0, 'producer_math_imports': 0, 'complete_real_runner_implemented': False}
    print(json.dumps(result), flush=True)
    assert result['passed']


if __name__ == '__main__':
    main()

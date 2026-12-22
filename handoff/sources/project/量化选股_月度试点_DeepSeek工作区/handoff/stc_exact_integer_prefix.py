"""Evaluate the frozen STC rational recurrence on shared integer denominators."""

from collections import deque
from fractions import Fraction
from math import lcm


def macd_numerators(values, fast, slow):
    """Yield numerators with consecutive denominators differing by a fixed factor."""
    ratios = [x.as_integer_ratio() for x in values]
    input_den = lcm(*(d for _, d in ratios))
    ticks = [p * (input_den // q) for p, q in ratios]
    alpha_fast, alpha_slow = Fraction(2, fast + 1), Fraction(2, slow + 1)
    base = lcm(alpha_fast.denominator, alpha_slow.denominator)
    weight_fast, weight_slow = int(base * alpha_fast), int(base * alpha_slow)
    assert Fraction(weight_fast, base) == alpha_fast and Fraction(weight_slow, base) == alpha_slow
    relative_den = lcm(fast, slow)
    ema_fast = sum(ticks[slow - fast:slow]) * (relative_den // fast)
    ema_slow = sum(ticks[:slow]) * (relative_den // slow)
    yield ema_fast - ema_slow, base
    for tick in ticks[slow:]:
        price = tick * relative_den
        ema_fast = (base - weight_fast) * ema_fast + weight_fast * price
        ema_slow = (base - weight_slow) * ema_slow + weight_slow * price
        relative_den *= base
        yield ema_fast - ema_slow, base


def certified_integer(values, *, fast, slow, cycle, bits, bound_type):
    fast, slow = sorted((fast, slow))
    assert len(values) >= slow and 1 <= fast <= slow and cycle > 0
    recent = deque(maxlen=cycle)
    first, first_branches = [], []
    scale = 1 << bits
    held = bound_type(0, 0, bits)
    factors = None
    for value, base in macd_numerators(values, fast, slow):
        if factors is None:
            factors = [base ** j for j in range(cycle - 1, -1, -1)]
        recent.append(value)
        if len(recent) < cycle:
            continue
        comparable = [tick * factor for tick, factor in zip(recent, factors, strict=True)]
        low, high = min(comparable), max(comparable)
        if high > low:
            numerator = 100 * scale * (value - low)
            denominator = high - low
            held = bound_type(numerator // denominator, -((-numerator) // denominator), bits)
            first_branches.append("POSITIVE_EXACT_RANGE")
        else:
            first_branches.append("EXACT_ZERO_RANGE_HOLD")
        first.append((first[-1] + held).half() if first else held)

    lookback = slow - 1 + 2 * (cycle - 1)
    outputs, certificates = [], []
    held = bound_type(0, 0, bits)
    result = {"lookback": lookback, "outputs": outputs, "certificates": certificates,
              "first_branches": first_branches, "state": "CERTIFIED"}
    for i in range(cycle - 1, len(first)):
        window = first[i - cycle + 1:i + 1]
        low = bound_type(min(v.lo for v in window), min(v.hi for v in window), bits)
        high = bound_type(max(v.lo for v in window), max(v.hi for v in window), bits)
        distance = high - low
        ordinal = slow - 1 + (cycle - 1) + i
        if distance.lo > 0:
            delta = first[i] - low
            delta = bound_type(max(0, delta.lo), max(0, delta.hi), bits)
            ratio = delta.ratio100(distance)
            held = bound_type(max(0, ratio.lo), min(100 * scale, ratio.hi), bits)
            branch = "POSITIVE_RANGE_CERTIFIED"
        elif all(v.lo == v.hi == window[0].lo for v in window):
            branch = "EXACT_ZERO_RANGE_HOLD"
        else:
            result.update(state="RANGE_BRANCH_UNCERTIFIED", failed_output_ordinal=ordinal,
                          unresolved_range=distance.record())
            break
        outputs.append((outputs[-1] + held).half() if outputs else held)
        certificates.append({"input_ordinal": ordinal, "branch": branch, "range": distance.record(),
                             "held_fraction": held.record(), "output": outputs[-1].record()})
    return result

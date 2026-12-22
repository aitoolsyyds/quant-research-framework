"""Independent references for the frozen MCGD finite-step guard."""

from decimal import Decimal, DecimalException, localcontext
from math import copysign, isfinite, isnan


def divide_binary64(numerator, denominator):
    if denominator:
        return numerator / denominator
    if not numerator or isnan(numerator):
        return float("nan")
    return copysign(float("inf"), copysign(1.0, numerator) * copysign(1.0, denominator))


def guarded_binary64(values, length):
    """Replicate documented source operations without calling the native library."""
    level = values[0]
    states = [(level, 0)]
    holds = 0
    for close in values[1:]:
        ratio = divide_binary64(close, level)
        square = ratio * ratio
        proposal = level + divide_binary64(close - level, length * (square * square))
        if isfinite(proposal):
            level = proposal
        else:
            holds += 1
        states.append((level, holds))
    return states


def independent_after_decimal_failure(values, length, indices):
    """Keep the original Decimal oracle up to its failing step.

    Beyond that point use the separate binary64 implementation only when the
    frozen finite-step guard has actually held a nonfinite update in the prefix.
    """
    required = set(indices)
    prefix_decimal = {}
    failure = None
    with localcontext() as context:
        context.prec = 80
        level = Decimal(values[0])
        for i, price in enumerate(values):
            try:
                if i and level and price:
                    close = Decimal(price)
                    level += (close - level) / (Decimal(length) * (close / level) ** 4)
            except DecimalException:
                failure = i
                break
            if i in required:
                prefix_decimal[i] = level
    if failure is None:
        raise ValueError("The pinned Decimal failure could not be reproduced")
    binary = guarded_binary64(values, length)
    expected = {i: [prefix_decimal[i] if i < failure else (Decimal(binary[i][0]) if binary[i][1] else None)]
                for i in indices}
    return expected, failure, binary

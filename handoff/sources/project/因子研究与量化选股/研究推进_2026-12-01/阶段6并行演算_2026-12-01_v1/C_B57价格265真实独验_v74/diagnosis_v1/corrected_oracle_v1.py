"""C74 public oracle correction for two exact observed branches."""
from fractions import Fraction
import os

VERSION = 'C74_DOJI_FACTOR_AND_SORTINO_ZERO_DOWNSIDE_ORACLE_V1'


def doji(open_price, close_price, previous_high_low_ranges):
    if len(previous_high_low_ranges) != 10:
        raise ValueError('EXACT_PREVIOUS_TEN_CANDLES')
    body = abs(close_price - open_price)
    mean_range = sum(previous_high_low_ranges, Fraction()) / 10
    return 100 if body <= mean_range / 10 else 0


def sortino_branch(returns, mar=Fraction()):
    deviations = [r - mar for r in returns]
    if not deviations:
        raise ValueError('EXACT_RETURNS_REQUIRED')
    if any(d < 0 for d in deviations):
        return 'STANDARD_DEFINED_FINITE'
    return 'POSITIVE_INFINITY' if any(d > 0 for d in deviations) else 'NAN_ZERO_OVER_ZERO'


if __name__ == '__main__':
    ten_ranges = [Fraction(2)] * 10
    assert doji(Fraction(10), Fraction('10.20'), ten_ranges) == 100
    assert doji(Fraction(10), Fraction('10.21'), ten_ranges) == 0
    assert doji(Fraction(10), Fraction('9.81'), ten_ranges) == 100
    assert doji(Fraction(0), Fraction(0), [Fraction(0)] * 10) == 100
    assert Fraction('0.21') <= sum(ten_ranges) / 10
    try:
        doji(Fraction(10), Fraction(10), ten_ranges + [Fraction(1000)])
    except ValueError as error:
        assert str(error) == 'EXACT_PREVIOUS_TEN_CANDLES'
    else:
        raise AssertionError('Current bar was accepted into the threshold')
    assert sortino_branch([Fraction(0)] * 18 + [Fraction('0.1')] * 2) == 'POSITIVE_INFINITY'
    assert sortino_branch([Fraction(0)] * 20) == 'NAN_ZERO_OVER_ZERO'
    assert sortino_branch([Fraction(0)] * 19 + [Fraction('-0.1')]) == 'STANDARD_DEFINED_FINITE'
    assert sortino_branch([Fraction('0.01')] * 20, Fraction('0.01')) == 'NAN_ZERO_OVER_ZERO'
    assert sortino_branch([Fraction('0.01')] * 19 + [Fraction(0)], Fraction('0.01')) == 'STANDARD_DEFINED_FINITE'
    print(f'PASS pid={os.getpid()} version={VERSION} checks=11', flush=True)

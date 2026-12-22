import copy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction as F
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import oracle
from stc_reference import (ENGINEERING_VERSION, LOOKBACK, SCALE, check_result_certificate,
                           digest, export_proof, series, stochastic)


def fraction_literal(values):
    """Small exact reference using direct rational arithmetic and independent rolling windows."""
    x = list(map(F, values))
    fast, slow = sum(x[27:50]) / 23, sum(x[:50]) / 50
    macd = [fast - slow]
    for price in x[50:]:
        fast += (price - fast) / 12
        slow += 2 * (price - slow) / 51
        macd.append(fast - slow)

    def transform(points):
        out, level = [], F(0)
        for end in range(10, len(points)+1):
            ascending = sorted(points[end-10:end])
            if ascending[0] < ascending[-1]:
                level = 100 * (points[end-1]-ascending[0]) / (ascending[-1]-ascending[0])
            out.append((out[-1]+level)/2 if out else level)
        return out

    return transform(transform(macd))


def bounds(row):
    return tuple(F(Decimal(row['decimal_outward'][side])) for side in ('lo', 'hi'))


def sign(row):
    row['certificate_binding_sha256'] = digest(dict(
        certificate=row['certificate'], source_seed_identity_sha256=row['seed_identity_sha256'],
        candidate_scope_sha256=row['candidate_scope_sha256'],
        key=(row['period_id'], row['source_id'], row['component_id']),
        signal_at=row['signal_available_at']))


class STC(unittest.TestCase):
    def test_constant_and_exact_linear_zero_range(self):
        for prices in ([23.0]*80, [500.0+i/8 for i in range(80)]):
            result = series(prices, {67, 79})
            for record in result.values():
                self.assertEqual(record['expected'], 0.0)
                self.assertEqual(bounds(record), (0, 0))
                self.assertEqual(record['final_second_range_certificate']['branch'],
                                 'EXACT_ZERO_RANGE_HOLD')
        with self.assertRaisesRegex(ValueError, 'WARM_PREFIX'):
            series([23.0]*67, {67})

    def test_step_literal_and_nonconstant_fraction_witness(self):
        step = [17.0]*67 + [25.0]
        self.assertEqual(series(step, {67})[67]['expected'], 100.0)
        prices = [20 + (i*i % 211)/8 for i in range(85)]
        exact = fraction_literal(prices)
        self.assertGreater(len(set(exact)), 6)
        ordinals = set(range(LOOKBACK, len(prices)))
        whole = series(prices, ordinals)
        for ordinal, row in whole.items():
            lo, hi = bounds(row)
            self.assertLessEqual(lo, exact[ordinal-LOOKBACK])
            self.assertLessEqual(exact[ordinal-LOOKBACK], hi)
            target = exact[ordinal-LOOKBACK]
            error = abs(F.from_float(row['expected']) - target)
            self.assertLessEqual(error, F(1, 10**12) + abs(target) / 10**10)
        self.assertEqual(whole[73], series(prices[:74], {73})[73])

    def test_hold_previous_and_ambiguous_256_bit_range(self):
        previous = (13*SCALE, 13*SCALE)
        self.assertEqual(stochastic([(2,2)]*10, previous, SCALE),
                         ('EXACT_ZERO_RANGE_HOLD', previous, (0,0)))
        self.assertEqual(stochastic([(2,3)]*10, previous, SCALE),
                         ('RANGE_BRANCH_UNCERTIFIED', None, (-1,1)))
        self.assertEqual(export_proof((0, SCALE))['status'], 'ERROR_BOUND_EXCEEDS_FIXED_TOL')

    def test_missing_late_and_calendar_year_boundary(self):
        core = oracle.load_public(oracle.B129, oracle.B129_SHA, '_stc_public_test_valid_close')
        start = datetime(2009,11,1,21,tzinfo=timezone.utc)
        times = [start+timedelta(days=i) for i in range(68)]
        dates = [t.date().isoformat() for t in times]
        end = dates[-1]
        positions = {d:i for i,d in enumerate(dates)}
        clocks = dict(zip(dates, times, strict=True))
        rows = {d:dict(close=25.0 if d==end else 17.0,
                       assumed_available_at=clocks[d], field_issue_mask=0,
                       original_row_group=3, original_row_offset=i, source_row_id=100+i)
                for i,d in enumerate(dates)}

        def gate(seed=dates[0]):
            return oracle.derive('TALIB::STC', 7, end, seed, dates, positions, rows,
                                 clocks, clocks[end], core)

        self.assertEqual((dates[0][:4], end[:4]), ('2009','2010'))
        self.assertEqual(gate()['state'], 'PENDING_CERTIFICATE_NUMERIC_INDEPENDENT')
        self.assertEqual(gate()['prefix_bars'], 68)
        self.assertEqual(series([rows[d]['close'] for d in dates], {67})[67]['expected'], 100.0)
        self.assertEqual(gate(dates[1])['reason_code'], 'INSUFFICIENT_DECLARED_SEED_WARMUP')
        self.assertEqual(gate(None)['reason_code'], 'NO_NATIVE_OBSERVATION_BY_ENDPOINT')
        rows[dates[3]]['assumed_available_at'] = clocks[end]+timedelta(seconds=1)
        self.assertEqual(gate()['state'], 'HELD')
        del rows[dates[3]]
        self.assertEqual(gate()['reason_code'], 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET')

    def test_numeric_proof_rejects_forged_but_rebound_artifact(self):
        prices = [17.0]*67 + [25.0]
        expected = series(prices, {67})[67]
        expected['key'] = ['2010-01-07','SHARADAR:7','TALIB::STC','outReal']
        proof = expected['export_certificate']
        actual = dict(zip(('period_id','security_id','source_id','component_id'),
                          expected['key'], strict=True))
        actual.update(status='FINITE', raw=100.0, signal_available_at='2010-01-08T21:00:01+00:00',
                      seed_identity_sha256='a'*64, candidate_scope_sha256='b'*64,
                      certificate={'certificate_status':'CERTIFIED_RATIONAL_TARGET',
                      'engineering_version':ENGINEERING_VERSION, 'enclosure':expected['enclosure'],
                      'export_certificate':proof, 'history_outputs':1,
                      'first_range_branches':['EXACT_ZERO_RANGE_HOLD']*9+['POSITIVE_EXACT_RANGE'],
                      'second_range_certificates':[expected['final_second_range_certificate']],
                      'max_abs_error_bound':proof['max_abs_error_bound'],
                      'endpoint_tolerance_bounds':proof['endpoint_tolerance_bounds']})
        sign(actual)
        check_result_certificate(expected, actual)
        for bad, pattern in (
            (lambda row: row.update(raw=99.0), 'BINARY64_BITS'),
            (lambda row: row['certificate']['enclosure'].update(lo='0'), 'ENDPOINT_CERTIFICATE'),
            (lambda row: row['certificate']['export_certificate'].update(endpoint_checks=[False,True]),
             'ENDPOINT_CERTIFICATE'),
            (lambda row: row['certificate']['second_range_certificates'][0].update(input_ordinal=66),
             'BRANCH_HISTORY'),
        ):
            changed = copy.deepcopy(actual)
            bad(changed)
            sign(changed)
            with self.assertRaisesRegex(ValueError, pattern):
                check_result_certificate(expected, changed)


if __name__ == '__main__':
    unittest.main(verbosity=2)

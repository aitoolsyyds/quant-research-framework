"""Public deterministic check of the independent route wiring before any annual quote read."""
from datetime import date,datetime,timedelta,timezone
import math
import unittest

import oracle
import plan as p

CORE=oracle.load_public(oracle.B129,oracle.B129_SHA,'_public_test_b129')

class PublicOracle(unittest.TestCase):
    def setUp(self):
        self.days=[(date(2009,11,1)+timedelta(days=i)).isoformat() for i in range(90)]
        self.pos={d:i for i,d in enumerate(self.days)}
        self.ready={d:datetime.fromisoformat(d).replace(tzinfo=timezone.utc)+timedelta(hours=21) for d in self.days}
        self.observed={d:dict(close=float(i+1),assumed_available_at=self.ready[d],field_issue_mask=0,
                              original_row_group=0,original_row_offset=i,source_row_id=i) for i,d in enumerate(self.days)}

    def at(self,sid,last=89,seed=0,boundary='PROVED'):
        d=self.days[last]
        return oracle.derive('TALIB::'+sid,186092,d,self.days[seed] if seed is not None else None,
               self.days,self.pos,self.observed,self.ready,self.ready[d]+timedelta(seconds=1),CORE,boundary=boundary)

    def test_ascending_exact_ema_rsi_and_sma_cross_boundary(self):
        self.assertEqual(self.at('SMA')['expected_exact'],{'numerator':'151','denominator':'2'})
        self.assertTrue(math.isclose(self.at('EMA')['expected'],75.5,abs_tol=1e-12))
        self.assertEqual(self.at('RSI')['expected'],100)
        self.assertEqual(self.at('RSI')['seed_date'],self.days[0])
        self.assertEqual(self.at('RSI')['prefix_bars'],90)
        self.assertEqual(self.at('SMA')['dependency_count'] if 'dependency_count' in self.at('SMA') else len(self.at('SMA')['dependencies']),30)

    def test_missing_required_legacy_day_cannot_reset_recursive_seed(self):
        del self.observed[self.days[6]]
        self.assertEqual(self.at('EMA')['reason_code'],'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET')
        self.assertEqual(self.at('RSI')['prefix_bars'],90)
        self.assertEqual(self.at('SMA')['state'],'FINITE')

    def test_true_absence_unknown_and_short_warmup_remain_distinct(self):
        self.assertEqual((self.at('EMA',seed=None)['state'],self.at('EMA',seed=None)['reason_code']),
                         ('SOURCE_NULL','NO_NATIVE_OBSERVATION_BY_ENDPOINT'))
        self.assertEqual((self.at('RSI',boundary='UNKNOWN')['state'],self.at('RSI',boundary='UNKNOWN')['reason_code']),
                         ('HELD','UNKNOWN_EARLIER_NATIVE_PREFIX'))
        self.assertEqual((self.at('RSI',last=13)['state'],self.at('RSI',last=13)['reason_code']),
                         ('SOURCE_NULL','INSUFFICIENT_DECLARED_SEED_WARMUP'))

    def test_late_clock_is_held_without_future_dependency_clock(self):
        d=self.days[89]
        self.observed[d]['assumed_available_at']=self.ready[d]+timedelta(days=2)
        z=self.at('EMA')
        self.assertEqual(z['state'],'HELD')
        self.assertEqual(z['latest_input_available_at'],self.ready[self.days[88]].isoformat())

    def test_stc_certificate_gap_is_explicit_and_no_fake_value(self):
        z=self.at('STC')
        self.assertIsNone(z['expected'])
        self.assertTrue(z['stc_numeric_pending'])
        self.assertEqual(z['state'],'PENDING_CERTIFICATE_NUMERIC_INDEPENDENT')

    def test_stream_full_key_hash_agrees_with_simple_canonical_grid(self):
        dates=['2010-01-04','2010-01-05']; targets={172:[dates[0],dates[1]],10284:[dates[0]]}
        components=[('SRC::A','a'),('SRC::A','z'),('SRC::B','x')]
        bounded,n=p.full_key_hash(dates,targets,components)
        direct=p.digest(sorted([d,f'SHARADAR:{n}',s,c] for n,ds in targets.items() for d in ds for s,c in components))
        self.assertEqual(bounded,direct)
        self.assertEqual(n,{dates[0]:6,dates[1]:3})

if __name__=='__main__':
    unittest.main(verbosity=2)

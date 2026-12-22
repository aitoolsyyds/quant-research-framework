import unittest
from fractions import Fraction as F
from che_corrections_v1 import calculate

class Context:
    def __init__(self, current, previous=None):
        self.rows={0:current,12:previous or {}}
    def value(self, field, lag=0):
        return self.rows[lag][field]

class CashCorrections(unittest.TestCase):
    def run_factor(self,name,c):return calculate('OSAP:2026.10:'+name,c)
    def test_salecash(self):
        self.assertEqual(self.run_factor('salecash',Context(dict(revenue=260174,cashneq=48844,investmentsc=51713))),F(260174,100557))
    def test_delcoa_uses_investments_in_both_periods(self):
        c=Context(dict(assetsc=100,cashneq=10,investmentsc=20,assets=200),dict(assetsc=80,cashneq=5,investmentsc=10,assets=180))
        self.assertEqual(self.run_factor('DelCOA',c),F(5,190))
    def test_currat_reported_assets_do_not_require_cash(self):
        self.assertEqual(self.run_factor('currat',Context(dict(assetsc=100,liabilitiesc=50))),2)
    def test_currat_fallback_includes_investments(self):
        self.assertEqual(self.run_factor('currat',Context(dict(assetsc=None,cashneq=10,investmentsc=20,receivables=30,inventory=40,liabilitiesc=50))),2)
    def test_currat_missing_investments_not_zero(self):
        with self.assertRaisesRegex(ValueError,'MISSING_BROAD'):
            self.run_factor('currat',Context(dict(assetsc=None,cashneq=10,investmentsc=None)))
    def test_explicit_zero_investments_is_valid(self):
        self.assertEqual(self.run_factor('salecash',Context(dict(revenue=100,cashneq=20,investmentsc=0))),5)
    def test_pchcurrat_fallback_uses_both_periods(self):
        c=Context(dict(assetsc=None,cashneq=10,investmentsc=20,receivables=30,inventory=40,liabilitiesc=50),dict(assetsc=None,cashneq=5,investmentsc=5,receivables=20,inventory=20,liabilitiesc=50))
        self.assertEqual(self.run_factor('pchcurrat',c),1)
    def test_missing_assets_or_liabilities_preserves_author_null_policy(self):
        self.assertEqual(self.run_factor('pchcurrat',Context(dict(assetsc=100,liabilitiesc=None,payables=None),dict(assetsc=50,liabilitiesc=50))),0)
    def test_zero_denominator_not_finite(self):
        with self.assertRaisesRegex(ValueError,'NONFINITE'):
            self.run_factor('currat',Context(dict(assetsc=100,liabilitiesc=0)))
    def test_zero_previous_ratio_is_not_filled_to_zero(self):
        with self.assertRaisesRegex(ValueError,'NONFINITE'):
            self.run_factor('pchcurrat',Context(dict(assetsc=0,liabilitiesc=50),dict(assetsc=0,liabilitiesc=50)))
    def test_salecash_zero_denominator_is_held(self):
        with self.assertRaisesRegex(ValueError,'ZERO_DIVISION'):
            self.run_factor('salecash',Context(dict(revenue=0,cashneq=0,investmentsc=0)))
    def test_unknown_quality_or_future_is_not_swallowed(self):
        class Rejected:
            def value(self,field,lag=0):raise ValueError('FUTURE_OR_REJECTED')
        with self.assertRaisesRegex(ValueError,'FUTURE_OR_REJECTED'):self.run_factor('DelCOA',Rejected())


class CashMappedReadTests(unittest.TestCase):
    def test_wrapper_keeps_requested_lag_and_non_cash_roles(self):
        from che_corrections_v1 import BroadCashReadContext
        class Reads:
            def __init__(self):self.used=[]
            def read(self,field,lag=0,role='raw'):
                self.used.append((field,lag,role))
                return dict(cashneq=10,investmentsc=20,assets=100)[field]
        c=Reads();w=BroadCashReadContext(c)
        self.assertEqual(w.read('cashneq',12),30)
        self.assertEqual(w.read('assets',36,role='at_x'),100)
        self.assertEqual(c.used,[('cashneq',12,'raw'),('investmentsc',12,'raw'),('assets',36,'at_x')])
    def test_wrapper_does_not_mask_invalid_investment(self):
        from che_corrections_v1 import BroadCashReadContext
        class Reads:
            def read(self,field,lag=0,role='raw'):
                if field=='investmentsc':raise ValueError('SOURCE_INVALID')
                return 10
        with self.assertRaisesRegex(ValueError,'SOURCE_INVALID'):BroadCashReadContext(Reads()).read('cashneq')
    def test_jkp_override_does_not_touch_fna_or_unrelated_ids(self):
        from che_corrections_v1 import calculate_jkp
        with self.assertRaisesRegex(ValueError,'UNREGISTERED'):
            calculate_jkp('JKP-EXT251:fna_gr1a',None,100,None)

class CurrentEntryTests(unittest.TestCase):
    def test_current_entry_preserves_new_version_on_result(self):
        from current import calculate_corrected
        result=calculate_corrected('OSAP:2026.10:salecash',Context(dict(revenue=100,cashneq=10,investmentsc=10)))
        self.assertEqual(result['raw'],5)
        self.assertEqual(result['project_version'],'SHARADAR_BROAD_CASH_MAPPING_RESEARCH_V1')
        self.assertFalse(result['compustat_exact_equivalence_claimed'])
    def test_current_entry_rejects_wrong_jkp_operator(self):
        from current import calculate_corrected
        with self.assertRaisesRegex(ValueError,'WRONG_SELECTED'):
            calculate_corrected('JKP153:cash_at',None,count=100,original_calculate=lambda *args:0)

if __name__=='__main__':unittest.main()

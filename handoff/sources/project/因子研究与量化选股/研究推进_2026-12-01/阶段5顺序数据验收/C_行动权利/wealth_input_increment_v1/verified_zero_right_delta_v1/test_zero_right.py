"""Artificial date/class/right boundaries only."""
import unittest
from zero_right import assess
P={'security_id':'SHARADAR:197799','expected_entry_at':'2023-04-03T13:30:00+00:00','expected_exit_at':'2023-10-02T13:30:00+00:00'}
E={'security_id':'SHARADAR:197799','effective_date':'2023-09-29','primary_common_and_related_equity_cancellation_verified':True}
def check(plan=None,proof=None,**kw):
 args=dict(entry_quote_valid=True,other_rights_unresolved=False,retained_cash_components=False);args.update(kw)
 return assess(P if plan is None else plan,E if proof is None else proof,**args)
class Tests(unittest.TestCase):
 def test_actual_after_date(self):
  r=check();self.assertTrue(r['verified_zero_right_input']);self.assertEqual(r['economic_terminal_value'],0);self.assertFalse(r['missing_market_quote_filled'])
 def test_before_or_effective_day_no_zero(self):
  for day in ['2023-05-03','2023-09-01','2023-09-29']:
   p={**P,'expected_exit_at':day+'T13:30:00+00:00'}
   self.assertFalse(check(p)['verified_zero_right_input'])
 def test_class_is_exact(self):
  self.assertFalse(check({**P,'security_id':'SHARADAR:197798'})['verified_zero_right_input'])
 def test_other_right_or_cash_not_totalzero(self):
  self.assertFalse(check(other_rights_unresolved=True)['verified_zero_right_input'])
  self.assertFalse(check(retained_cash_components=True)['verified_zero_right_input'])
 def test_unknown_primary_no_zero(self):
  self.assertFalse(check(proof={**E,'primary_common_and_related_equity_cancellation_verified':False})['verified_zero_right_input'])
 def test_missing_entry_stays_unusable(self):
  self.assertFalse(check(entry_quote_valid=False)['verified_zero_right_input'])
 def test_later_entry_not_old_claim(self):
  p={**P,'expected_entry_at':'2023-09-29T13:30:00+00:00'}
  self.assertFalse(check(p)['verified_zero_right_input'])
if __name__=='__main__':unittest.main(verbosity=2)

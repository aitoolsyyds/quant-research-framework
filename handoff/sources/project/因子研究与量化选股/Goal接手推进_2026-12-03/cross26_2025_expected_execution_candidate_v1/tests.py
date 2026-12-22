import unittest,ast
import run as R
import recover as A
class Cases(unittest.TestCase):
 def test_preflight(self):self.assertEqual(R.preflight()['samples'],312)
 def test_reviewed_main_code(self):self.assertIs(R.main.__code__,R.old.main.__code__)
 def test_reviewed_promotion_code(self):self.assertIs(A.promotion.__code__,A.old.promotion.__code__)
 def test_phase_scope_2025(self):
  c=R.phase_source();self.assertIn('scopes/2025/bucket_00/build_expected.py',c);self.assertNotIn('scopes/2024/bucket_00',c)
 def test_phase_keeps_budget(self):self.assertIn('cap=1<<30',R.phase_source())
 def test_reject_wrong_task(self):
  with self.assertRaises(AssertionError):A.promotion('cross26.2024.bucket00.expected')
 def test_oracle_guards_unchanged(self):
  t=(A.OWN/'build_expected.py').read_text()
  for n in ['CALENDAR_ONLY_ORACLE_ACCESS_FORBIDDEN','CALENDAR_ONLY_ORACLE_REFERENCE_FORBIDDEN','FINITE_CASE_REQUIRES_EXACT_LITERAL_AND_RAW_FIELD_INDEPENDENT_READBACK_BEFORE_ADOPTION']:self.assertIn(n,t)
 def test_actual_input_owner(self):
  d=A.input_admission();self.assertTrue(d['admitted']);self.assertEqual(len(d['evidence']),9)
if __name__=='__main__':unittest.main()

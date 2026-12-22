import unittest
import run as R
class Cases(unittest.TestCase):
 def test_preflight(self):self.assertEqual(R.preflight()['years'],['2021','2022','2023'])
 def test_fixed_future_only(self):
  with self.assertRaises(ValueError):R.E.task('2020')
 def test_original_dispatch_code(self):self.assertIs(R.E.dispatch.__code__,R.E.OLD.dispatch.__code__)
 def test_new_native_owner(self):self.assertEqual(R.E.native_root('2021'),R.H/'years/2021')
 def test_no_factor_dispatch(self):
  with self.assertRaises(ValueError):R.E.dispatch('2021','compute',R.E.task('2021'))
if __name__=='__main__':unittest.main()

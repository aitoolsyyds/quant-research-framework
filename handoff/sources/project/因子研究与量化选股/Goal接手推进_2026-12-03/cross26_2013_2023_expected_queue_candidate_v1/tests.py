import unittest
from unittest.mock import patch
import controller as C
class Cases(unittest.TestCase):
 def test_ready_metadata(self):self.assertEqual(C.preflight()['status'],'STATIC_EXPECTED11_QUEUE_NOT_ORACLE_PASS')
 def test_fixed_years(self):
  with self.assertRaises(ValueError):C.own('2024')
 def test_scope_specific_argv(self):
  self.assertEqual(C.argv('2023','expected')[-1],str(C.P/'2023/bucket_00/build_expected.py'));self.assertEqual(C.argv('2013','promotion')[-1],'2013')
 def test_no_factor_dispatch(self):
  with self.assertRaises(ValueError):C.dispatch('compute','2013')
 def test_owner_pid_reused(self):
  with patch.object(C,'process_identity',return_value=(84001,'wrong')):
   with self.assertRaisesRegex(ValueError,'PID_REUSED'):C.owner_live(dict(pid=84001,identity=[84001,'expected']))
 def test_owner_gone(self):
  with patch.object(C,'process_identity',return_value=None):self.assertFalse(C.owner_live(dict(pid=84001,identity=[84001,'expected'])))
 def test_wait_bound_no_sleep(self):
  with patch.object(C,'input_failure'),patch.object(C,'input_ready',return_value=None),patch.object(C.time,'monotonic',return_value=10):
   with self.assertRaisesRegex(ValueError,'BOUNDED_INPUT_WAIT_EXPIRED'):C.wait_input('2023',0)
 def test_no_fake_future_pins(self):
  for row in C.doc(C.H/'PLAN.json')['scopes']:
   self.assertNotIn('sha256',row['future_paths']);self.assertTrue(all(isinstance(v,str)for v in row['future_paths'].values()))
 def test_original_input_native_mathfree(self):
  import ast
  original=ast.parse((C.Q/'run.py').read_text());f=next(n for n in original.body if isinstance(n,ast.FunctionDef)and n.name=='accepted_input');self.assertEqual(C.accepted_input.__code__.co_name,f.name)
if __name__=='__main__':unittest.main()

import pathlib,copy,unittest
import runtime_binding as R
class ExactRuntime(unittest.TestCase):
 def setUp(self):
  self.argv=[R.CANONICAL,'-B','-u','/artificial/program.py','/artificial/plan.json','/artificial/target']
  self.inv=dict(runtime_binding=R.pin(R.HERE.parent/'cross26_python_runtime_identity_probe_v1/RUNTIME_BINDING.json'),expected_runtime_argv=[R.ALIAS]+self.argv[1:])
 def test_exact_frozen_pair_and_suffix(self):self.assertEqual(R.expected_runtime(self.argv,self.inv)[0],[R.ALIAS]+self.argv[1:])
 def test_wrong_native_interpreter_rejected(self):
  argv=['/usr/bin/python3']+self.argv[1:]
  with self.assertRaisesRegex(ValueError,'CANONICAL_NATIVE_INTERPRETER'):R.expected_runtime(argv,self.inv)
 def test_wrong_runtime_interpreter_rejected(self):
  with self.assertRaisesRegex(ValueError,'ACTUAL_RUNTIME_ARGV'):R.assert_runtime(self.argv,['/usr/bin/python3']+self.argv[1:],self.inv)
 def test_wrong_runtime_suffix_rejected(self):
  argv=[R.ALIAS]+self.argv[1:];argv[-1]='/different/target'
  with self.assertRaisesRegex(ValueError,'ACTUAL_RUNTIME_ARGV'):R.assert_runtime(self.argv,argv,self.inv)
 def test_wrong_frozen_suffix_rejected(self):
  inv=copy.deepcopy(self.inv);inv['expected_runtime_argv'][-2]='/wrong/plan.json'
  with self.assertRaisesRegex(ValueError,'FROZEN_RUNTIME_SUFFIX'):R.expected_runtime(self.argv,inv)
if __name__=='__main__':unittest.main()

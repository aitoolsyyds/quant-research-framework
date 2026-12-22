import unittest,ast,pathlib
import controller as C
class MetadataEntry(unittest.TestCase):
 def test_original_expected_and_promotion_code_objects(self):
  self.assertIs(C.phase_argv.__code__,C.C.original.argv.__code__);self.assertIs(C.promote.__code__,C.prior.promote.__code__);self.assertIs(C.phase_outputs_original.__code__,C.C.original.phase_outputs.__code__);self.assertIs(C.supervisor_factory.__code__,C.C.supervisor_factory.__code__)
 def test_only_original2012_task(self):
  self.assertEqual(C.job(C.SCOPE)['keys'],279162)
  for task in ['cross26.00.2011','cross26.01.2012','cross26.00.2025']:
   with self.assertRaisesRegex(ValueError,'ONLY2012'):C.job(task)
 def test_forbidden_prepare_factor_dispatch(self):
  for kind in ['prepare','input_qa','compute','check']:
   with self.assertRaisesRegex(ValueError,'PROMOTION_ONLY'):C.dispatch(kind,C.TASK)
 def test_expected_original_generated_builder(self):
  self.assertEqual(C.phase_argv(C.TASK,'expected')[-1],str(C.OWN/'build_expected.py'));self.assertEqual(C.phase_argv(C.TASK,'promotion')[-3:],[str(C.H/'recover.py'),'promotion',C.TASK])
 def test_planner_only_metadata_basis_pointer(self):
  fn=C.planner_function();original=C.C.segment_plans
  self.assertEqual(fn.__code__.co_argcount,original.__code__.co_argcount)
  # Constant sequence identical after reversing the one source-basis pointer.
  new=tuple('cross26_2011_failed_prefix_validation_plan_v3/PLAN.json'if x==C.H.name+'/SOURCE_BASIS_PLAN.json'else x for x in fn.__code__.co_consts)
  self.assertEqual(new,original.__code__.co_consts)
if __name__=='__main__':unittest.main()

import unittest,json
import planner as P
class NativeMetadata(unittest.TestCase):
 def fixture(self):
  b=P.doc(P.pin(P.OLD/'INPUT_BINDING.json'));return P.doc(b['capsule']),P.doc(b['input_qa']),b
 def test_actual_native_input_provenance(self):
  p=P.native_input_contract(*self.fixture());self.assertEqual(p['kind'],'ORIGINAL_NATIVE_YEAR_INPUT');self.assertFalse(p['same_year_hardlink_reuse'])
 def test_fake_reuse_field_rejected(self):
  cp,qa,b=self.fixture();cp['year_input_reuse']={}
  with self.assertRaisesRegex(ValueError,'NATIVE_NOT_HARDLINK'):P.native_input_contract(cp,qa,b)
 def test_wrong_native_prepare_receipt_rejected(self):
  cp,qa,b=self.fixture();qa['prepare_exit']=dict(qa['prepare_exit'],sha256='wrong')
  with self.assertRaisesRegex(ValueError,'PREPARE_BINDING'):P.native_input_contract(cp,qa,b)
 def test_only_metadata_adaptation_sites(self):
  fn,edits=P.adapted_function();self.assertEqual(edits,['native_closure','source_basis','native_queue']);self.assertEqual(fn.__code__.co_argcount,P.A.C.segment_plans.__code__.co_argcount)
if __name__=='__main__':unittest.main()

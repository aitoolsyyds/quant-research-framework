import unittest,json
from unittest.mock import patch
import controller as C
class ThinBridge(unittest.TestCase):
 def test_original_phase_code_objects_preserved(self):
  self.assertIs(C.phase_dispatch.__code__,C.original.dispatcher.__code__);self.assertIs(C.phase_outputs.__code__,C.original.phase_outputs.__code__);self.assertIs(C.phase_argv.__code__,C.original.argv.__code__);self.assertIs(C.make_validation.__code__,C.service.make_validation.__code__)
 def test_all63_original_owner_and_keys(self):
  jobs=C.original.jobs();self.assertEqual(len(jobs),63);self.assertEqual(sum(r['keys']for r in jobs),15642042);self.assertEqual({r['bucket']for r in jobs},set(range(1,64)))
 def test_monolithic_compute_check_rejected_before_dispatch(self):
  for phase in ['compute','check']:
   with self.assertRaisesRegex(ValueError,'PREPARATION_ONLY'):C.dispatch(phase,'ARTIFICIAL')
 def test_expected_argv_original_adapter_not_new_oracle(self):
  r=C.original.jobs()[0];self.assertEqual(C.phase_argv(r['scope'],'expected')[-1],str(C.Path(r['owner'])/'build_expected.py'));self.assertEqual(C.phase_argv(r['scope'],'metadata')[-3:], [str(C.H/'recover.py'),'metadata',r['scope']])
 def test_no_fake_failed_prefix_or_root_factor_selection(self):
  q=dict(scope='ARTIFICIAL',validated_prefix_groups=[{'fake':True}],original_failed_prefix_reused=True)
  with patch.object(C,'doc',return_value=q):
   with self.assertRaisesRegex(ValueError,'FRESH_SCOPE_NO_FAILED_PREFIX'):C.run_segments({'scope_queue':{},'scope':'ARTIFICIAL'},None)
 def test_validated_job_rejects_other_scope_receipt(self):
  q=dict(request='request1',gold='gold',full_output_endpoints=252);job=dict(plan={'kind':'plan'},offsets=[0],expected_keys=5,sample_count=7)
  proof=dict(request='request2',gold='gold',scope={'bucket':1},offsets=[0],keys=5,full_output_endpoints=252,partial_check={'kind':'partial'})
  plan=dict(request='request1',gold='gold',scope={'bucket':1});docs={'proof':proof,'plan':plan,'partial':{'independent_samples':7},'exit':{},'launch':{}}
  item=dict(proof={'kind':'proof'},check_exit={'kind':'exit'},check_launch={'kind':'launch'})
  with patch.object(C,'doc',side_effect=lambda ref:docs[ref['kind']]),patch.object(C,'collect_receipt',return_value=None):
   with self.assertRaisesRegex(ValueError,'EXACT_SEGMENT_JOB_SCOPE'):C.validated_job(q,job,item)
 def test_fresh_fullcollect_rejects_prefix_before_io(self):
  with patch.object(C,'doc',return_value={'validated_prefix_groups':[{'fake':True}],'original_failed_prefix_reused':True}):
   with self.assertRaisesRegex(ValueError,'NO_FAKE_PREFIX'):C.full_collect_plan({},'/unused')
if __name__=='__main__':unittest.main()

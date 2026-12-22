import unittest,copy,json,ast,inspect
from pathlib import Path
from types import SimpleNamespace,FunctionType
import pair,provenance
class Cases(unittest.TestCase):
 def setUp(self):
  self.p={'days':['2024-12-12','2024-12-11'],'keys':214,'original_block_plan':{'path':'SYNTHETIC','sha256':'0'*64}}
  self.l=dict(pid=123,identity='synthetic',argv=['fixture','compute'],rss_cap=1<<30)
  self.e=dict(pid=123,identity='synthetic',native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=100)
  self.r=dict(pid=123,keys=214,same_runtime_and_pool=True,book_constructed=False,cold_QA_called=False,days=[dict(day=d,receipt={'path':'SYNTHETIC_'+d})for d in self.p['days']])
 def source(self,d=None,e=None,r=None):return provenance.endpoint_source(self.p,self.l,e or self.e,r or self.r,d or self.p['days'][0],self.l['argv'])
 def test_pair_real_metadata_frontdoor_no_math(self):
  ns,proof,p=pair.bound();self.assertEqual(p['days'],self.p['days']);self.assertEqual(p['keys'],214);self.assertEqual(len(p['sources']),77);self.assertEqual(proof['recovery']['inherited_sources'],0)
  old=pair.B.load(pair.B.V1/'tests.py','_pair_original_capture');facade=SimpleNamespace(**vars(pair.B));facade.bound=lambda ignored:(ns,proof);test=old.Cases();test.p=p;fn=old.Cases.test_original_compute_dataflow_reaches_c131_without_math;FunctionType(fn.__code__,fn.__globals__|dict(api=facade),fn.__name__)(test)
 def test_selected_axis_preserves_input_and_original_gold(self):
  p,_=pair.view();full,_=pair.original();self.assertEqual(p['source_pins'],full['source_pins']);self.assertEqual(p['sources'],full['sources']);self.assertEqual(p['original_gold_keys'],[k for k in full['original_gold_keys']if k[0]in p['days']]);self.assertTrue(set(p['days']).isdisjoint(['2024-12-18','2024-12-17']))
 def test_synthetic_pair_subsets_and_explicit_merge(self):
  sources={d:self.source(d)for d in self.p['days']};m=provenance.merge_source(self.p,sources,{d:{'path':'SYNTHETIC_COLD'}for d in sources},['2024-12-10','2024-12-09']);self.assertEqual(m['formal_credit'],0);self.assertTrue(m['old_single_date_native_verifier_must_not_be_reused'])
 def test_bool_exit_wrong_argv_wrong_day_rejected(self):
  for change in [dict(native_exit=False),dict(native_exit=1),dict(pid=999),dict(peak_sampled_rss=(1<<30)+1)]:
   with self.assertRaises(AssertionError):self.source(e=self.e|change)
  with self.assertRaises(AssertionError):provenance.endpoint_source(self.p,self.l,self.e,self.r,self.p['days'][0],['wrong'])
  with self.assertRaises(AssertionError):self.source('2024-12-18')
 def test_single_day_or_wrong_pool_cannot_impersonate_pair(self):
  for change in [dict(keys=107),dict(same_runtime_and_pool=False),dict(book_constructed=True),dict(days=[self.r['days'][0]])]:
   with self.assertRaises(AssertionError):self.source(r=self.r|change)
 def test_no_dispatch_no_start(self):
  self.assertFalse((pair.H/'ROOT_DISPATCH.json').exists());self.assertFalse(pair.readiness()['eligible_to_start_now'])
if __name__=='__main__':
 r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));pair.B.save(pair.H/'TEST_RESULT.json',dict(tests=r.testsRun,errors=len(r.errors),failures=len(r.failures),formula_calls=0,quote_payload_reads=0,real_native_started=False,provenance_fixtures='SYNTHETIC_NOT_NATIVE_RECEIPTS'));raise SystemExit(not r.wasSuccessful())

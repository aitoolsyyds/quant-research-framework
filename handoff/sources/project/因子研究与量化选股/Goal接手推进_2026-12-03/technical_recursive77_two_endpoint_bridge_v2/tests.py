import unittest,tempfile,json
from pathlib import Path
from types import SimpleNamespace
import bridge as b
class Stop(Exception):pass
class Cases(unittest.TestCase):
 def record(self,stage='compute',seconds=10):
  a=['SYNTHETIC',stage];l=dict(pid=123,identity=[123,'fixture'],argv=a,rss_cap=1<<30);e=dict(pid=123,identity=l['identity'],native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=100,seconds=seconds);t=dict(original_limit_seconds=7200.0,already_used_seconds=0,remaining_seconds=7200.0,threads=2,expected_argv=a)
  return dict(block='block_236',stage=stage,launch=l,exit=e,argv=a,time_binding=t,exit_pin=dict(path='SYNTHETIC_'+stage,sha256='0'*64))
 def test_pair_compute_once_and_storage_merge_aggregate(self):
  a=self.record();r=b.charges([a,a,self.record('storage',20),self.record('merge',30)],'block_236',dict(compute=7200,storage=7200));self.assertEqual(r['seconds'],dict(compute=10,storage=50));self.assertEqual(r['unique_native_phases'],3)
 def test_overflow_bool_and_conflicting_same_native_rejected(self):
  a=self.record();bad=self.record(seconds=11)
  for records,limits in [([a,bad],dict(compute=7200,storage=7200)),([a],dict(compute=9,storage=7200))]:
   with self.assertRaises(AssertionError):b.charges(records,'block_236',limits)
  a['exit']['native_exit']=False
  with self.assertRaises(AssertionError):b.charges([a],'block_236',dict(compute=7200,storage=7200))
 def test_original_cold_entry_uses_explicit_gate_before_payload(self):
  def gate(*a):raise Stop()
  f,proof=b.cold_function(SimpleNamespace(),gate)
  with self.assertRaises(Stop):f(Path('SYNTHETIC'),{})
  self.assertTrue(proof['numerical_encode_reader_sample_body_unchanged'])
 def test_pair_gone_and214_not_fake107(self):
  a=self.record();p=dict(days=['2024-12-12','2024-12-11'],keys=214,original_block_plan={'path':'SYNTHETIC'})
  r=dict(pid=123,keys=214,same_runtime_and_pool=True,book_constructed=False,cold_QA_called=False,days=[dict(day=d,receipt={'path':'SYNTHETIC'})for d in p['days']])
  s=b.validate_pair(p,a['launch'],a['exit'],r,p['days'][0],a['argv'],a['time_binding'],lambda pid:None);self.assertEqual(s['true_pair_compute_keys'],214)
  with self.assertRaises(AssertionError):b.validate_pair(p,a['launch'],a['exit'],r,p['days'][0],a['argv'],a['time_binding'],lambda pid:tuple(a['exit']['identity']))
if __name__=='__main__':
 r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));b.B.save(b.H/'TEST_RESULT.json',dict(tests=r.testsRun,errors=len(r.errors),failures=len(r.failures),formula_calls=0,real_native_started=False,fixtures='SYNTHETIC'));raise SystemExit(not r.wasSuccessful())

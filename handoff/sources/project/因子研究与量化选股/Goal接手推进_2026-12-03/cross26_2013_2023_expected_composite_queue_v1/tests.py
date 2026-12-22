from pathlib import Path
from types import SimpleNamespace
import unittest,copy
from unittest.mock import patch
import controller as C
class ReachedMetadataMathBoundary(Exception):pass
class Cases(unittest.TestCase):
 def test_actual_ready_source_frontdoors(self):self.assertIn('2020',C.preflight()['ready_input_years'])
 def test_exact2020_input_addresses(self):
  a=C.admission('2020');self.assertIn('cross26_2020_input_recovery_candidate_v1',a['capsule']['path']);self.assertIn('cross26_2020_input_recovery_candidate_v1',a['input_qa']['path'])
 def test_builder_math_definitions_preserved(self):
  for y in ['2013','2020']:
   a=C.admission(y);r,b,s,text,edits=C.prepared_source(y,a);self.assertEqual(len(edits),2);self.assertIn('FINITE_CASE_REQUIRES_EXACT_LITERAL_AND_RAW_FIELD_INDEPENDENT_READBACK_BEFORE_ADOPTION',text)
 def test_actual_promotion_frontdoor_new_addresses(self):
  for y in ['2013','2020']:
   a=C.admission(y);r,b,s,text,edits=C.prepared_source(y,a);fn,_=C.promotion_function(y,a);candidate=dict(request=b['request'],sample_plan=b['prespecified'],input_capsule=a['capsule'],adapter=dict(path=str(C.output(y)/'build_expected.py')),sample_count=s['sample_count'],values=[dict(key=x['key'])for x in s['samples']],production_operators_imported=False,production_factor_results_opened=False)
   def fakepin(p):
    return dict(path=str(p))if p in [C.output(y)/'EXPECTED_CANDIDATE.json',C.output(y)/'build_expected.py']else C.pin(p)
   def fakedoc(ref):
    if ref=={'test':'launch'}:return dict(pid=1,identity=[1,'start'],argv=C.argv(y,'expected'))
    if ref=={'test':'exit'}:return dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=1,identity=[1,'start'],peak_sampled_rss=10)
    if ref['path']==str(C.output(y)/'EXPECTED_CANDIDATE.json'):return candidate
    return C.doc(ref['path'])
   def stop(*a):raise ReachedMetadataMathBoundary
   fn.__globals__['common']=SimpleNamespace(pin=fakepin,doc=fakedoc,need=C.need);fn.__globals__['prepare']=SimpleNamespace(npz=stop)
   with self.assertRaises(ReachedMetadataMathBoundary):fn(C.source(y),{'test':'launch'},{'test':'exit'})
 def test_no_factor_dispatch(self):
  with self.assertRaises(ValueError):C.dispatch('compute','2020')
 def test_wait_bound_no_sleep(self):
  with patch.object(C,'admission',return_value=None),patch.object(C,'input_failure_new'),patch.object(C.time,'monotonic',return_value=10):
   with self.assertRaisesRegex(ValueError,'BOUNDED_NEW_INPUT_WAIT_EXPIRED'):C.wait_input('2023',0)
 def test_new_owner_pid_reuse_rejected(self):
  b=C.doc(C.H/'INPUT_OWNER_BINDING.json')
  with patch.object(C.C,'process_identity',return_value=(b['pid'],'wrong')):
   with self.assertRaisesRegex(ValueError,'PID_REUSED'):C.C.owner_live(b)
if __name__=='__main__':unittest.main()

import ast,json,pathlib,unittest
import adapter as A
P=pathlib.Path(__file__).absolute().parents[2]/'本地自动流水线_2026-12-03/other39_cross26/run.py'
class Tests(unittest.TestCase):
 def test_real_original_compiles_and_block_body_identical(self):
  code,ns,body=A.segment_compute(A.pin(P),[16,24]);self.assertTrue(body);self.assertEqual(ns['SELECTED'],(16,24));self.assertIsInstance(code,type(compile('pass','x','exec')))
 def test_exact_offset_bounds(self):
  self.assertEqual(A.offsets([248],252),(248,))
  for bad in [[],[0,0],[8,0],[1],[256],[0,8,16],[True]]:
   with self.assertRaises(ValueError):A.offsets(bad,252)
 def test_composite_categories_not_forged_native(self):
  old=dict(kind='FAILED_ORIGINAL_PREFIX',validation_status='ORIGINAL_ASSERTIONS_PASSED_FOR_FIXED_BLOCKS',exit=dict(source='OWN_SUBPROCESS_WAIT',native_exit=-15),launch_bound=True,input_code_request_bound=True,offsets=[0])
  new=dict(kind='NEW_NATIVE_SEGMENT',validation_status=old['validation_status'],exit=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=101),ready=dict(native_pid=101,offsets=[8]),offsets=[8],identity_bound=True)
  r=A.composite_provenance([old],[new],[0,8],202);self.assertNotIn('native_pid',r);self.assertEqual(r['metadata_merge_pid'],202);self.assertEqual(old['exit']['native_exit'],-15)
  with self.assertRaises(ValueError):A.composite_provenance([old],[new],[0,8,16],202)
  with self.assertRaises(ValueError):A.composite_provenance([old],[new,new],[0,8],202)
 def test_original_stream_checker_compiles_projection(self):
  import importlib.util,sys
  p=P.parents[2]/'Goal接手推进_2026-12-03/cross26_check_stream_v3/check_entry.py'
  sys.path.insert(0,str(p.parent));spec=importlib.util.spec_from_file_location('stream_source',p);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
  code,ns=A.partial_checker(m.source_function((P.parent/'check.py').read_text()),['2011-01-03']);self.assertEqual(ns['SEGMENT_DAYS'],frozenset(['2011-01-03']))
if __name__=='__main__': unittest.main()

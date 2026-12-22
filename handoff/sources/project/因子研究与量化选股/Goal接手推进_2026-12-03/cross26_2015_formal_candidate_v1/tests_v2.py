import unittest,copy,json
import formal as f
class Cases(unittest.TestCase):
 def setUp(self):
  self.r=f.doc(f.Y/'ROOT_FULL_SCOPE_ACCEPTANCE.json');self.a=f.doc(f.Y/'ACCEPTED_SCOPE.json');self.c=f.doc(self.a['collection']);self.p=f.doc(self.a['collect_plan']);self.l=f.doc(self.a['native']['launch']);self.e=f.doc(self.a['native']['exit'])
 def test_real_bound_record_and_original_inmemory_new_once_replay(self):
  r=f.collect();before=f.O.S.snapshot(f.O.S.CTL);added,after=f.changes(f.O.S.CTL,before,[r]);self.assertEqual(added,['cross26.00.2015']);self.assertEqual(f.changes(f.O.S.CTL,{'raw':after},[r]),([],{}));self.assertEqual(after[f.O.L.INDEX],before['raw'][f.O.L.INDEX]);self.assertEqual(json.loads(after[f.O.L.PROGRESS])[f.O.AXIS]['accepted_usable_factor_definitions'],0)
 def test_wrongscope_keys_usable_and_reference_rejected(self):
  for change in [dict(scope=self.r['scope']|{'year':'2025'}),dict(keys=243699),dict(accepted_usable_factor_definitions=1),dict(full_reference_pool_confirmed=True)]:
   with self.assertRaises(AssertionError):f.verify(self.r|change,self.a,self.c,self.p,self.l,self.e)
 def test_native_bool_wrongargv_wrongidentity_rejected(self):
  for e,l in [(self.e|{'native_exit':False},self.l),(self.e,self.l|{'argv':['wrong']}),(self.e|{'identity':[1,'wrong']},self.l)]:
   with self.assertRaises(AssertionError):f.verify(self.r,self.a,self.c,self.p,l,e)
if __name__=='__main__':
 r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));(f.H/'TEST_RESULT_V2.json').write_text(json.dumps(dict(tests=r.testsRun,errors=len(r.errors),failures=len(r.failures),official_write=False,formula_calls=0),indent=2));raise SystemExit(not r.wasSuccessful())

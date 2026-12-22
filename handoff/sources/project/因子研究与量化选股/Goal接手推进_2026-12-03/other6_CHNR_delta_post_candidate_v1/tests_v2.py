import unittest,json,ast
import post as p
class Cases(unittest.TestCase):
 @classmethod
 def setUpClass(cls):cls.record=p.collect();cls.before=p.S.snapshot(p.S.CTL)
 def test_real_delta_once_replay_and_base_bytes_unchanged(self):
  added,a=p.changes(p.S.CTL,self.before,[self.record]);self.assertEqual(added,[p.TASK]);self.assertEqual(p.changes(p.S.CTL,{'raw':a},[self.record]),([],{}));self.assertEqual(a[p.L.INDEX],self.before['raw'][p.L.INDEX]);self.assertTrue(a[p.L.EVENTS].startswith(self.before['raw'][p.L.EVENTS]));b=json.loads(self.before['raw'][p.L.PROGRESS]);c=json.loads(a[p.L.PROGRESS]);self.assertEqual(p.L.wire(b[p.BASE_AXIS]),p.L.wire(c[p.BASE_AXIS]));self.assertNotIn('accepted_bucket_years',c[p.AXIS]);self.assertEqual(c[p.AXIS]['accepted_native_years'],16)
 def test_actual_original_base_writer_mutation_preserves_delta(self):
  raw=p.Path(p.B.__file__).read_text();main=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='main');fn=next(n for n in main.body if isinstance(n,ast.FunctionDef)and n.name=='changes');ns=vars(p.B)|dict(TASK='SYNTHETIC_INMEMORY_BASE_WRITER_COMPAT_ONLY',AXIS=p.BASE_AXIS,EVENT=p.B.EVENT,evidence={'fixture':'ONLY_MEMORY_NO_POST'},rp=p.Path('SYNTHETIC_INMEMORY_RECEIPT_ONLY'))
  exec(compile(ast.Module(body=[fn],type_ignores=[]),str(p.B.__file__)+':unchanged_base_writer_inmemory_fixture','exec'),ns)
  _,withdelta=p.changes(p.S.CTL,self.before,[self.record]);_,after=ns['changes'](p.S.CTL,{'raw':withdelta},[]);before_json=json.loads(withdelta[p.L.PROGRESS]);after_json=json.loads(after[p.L.PROGRESS]);self.assertEqual(p.L.wire(before_json[p.AXIS]),p.L.wire(after_json[p.AXIS]));self.assertEqual(after_json[p.BASE_AXIS]['planned_keys'],61582770);self.assertEqual(after_json[p.BASE_AXIS]['accepted_bucket_years'],before_json[p.BASE_AXIS]['accepted_bucket_years']+1)
  _,basefirst=ns['changes'](p.S.CTL,self.before,[]);_,both=p.changes(p.S.CTL,{'raw':basefirst},[self.record]);self.assertEqual(p.L.wire(json.loads(both[p.L.PROGRESS])),p.L.wire(after_json))
 def test_zero_overlap_scope_keys_and_replay_drift_rejected(self):
  for change in [dict(zero_overlap_old=False),dict(keys=24145),dict(native_years=15),dict(native=1),dict(global_qualification_deployed=True)]:
   with self.assertRaises(AssertionError):p.changes(p.S.CTL,self.before,[self.record|change])
  _,a=p.changes(p.S.CTL,self.before,[self.record]);r=self.record|dict(evidence=self.record['evidence']|{'sha256':'0'*64})
  with self.assertRaises(AssertionError):p.changes(p.S.CTL,{'raw':a},[r])
if __name__=='__main__':
 r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));(p.H/'TEST_RESULT_V2.json').write_text(json.dumps(dict(tests=r.testsRun,errors=len(r.errors),failures=len(r.failures),official_write=False,base_writer_test='ACTUAL_ORIGINAL_CHANGES_OBJECT_SYNTHETIC_INMEMORY_TASK_ONLY'),indent=2));raise SystemExit(not r.wasSuccessful())

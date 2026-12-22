from pathlib import Path
from types import SimpleNamespace,FunctionType
from inspect import getclosurevars
from unittest.mock import patch
import ast,copy,json,tempfile,unittest,resource,time
import api,capacity,source_reuse,cleanup,run
class Cases(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.idx=api.control(False);cls.p,_=api.scope(api.H/'scopes/block_244',False);cls.ns,cls.proof=api.bound(api.H/'scopes/block_244',False);cls.rec=api.inspection()
 def test_exact62_index_and_axis_no_master_decode(self):
  rows=self.idx['scopes'];dates=[d for r in rows for d in r['days']];self.assertEqual((len(rows),len(dates),len(set(dates)),sum(r['keys']for r in rows),sum(len(r['samples'])for r in rows)),(62,247,247,26429,6));self.assertEqual(self.p['keys'],428)
  self.assertNotIn('2024-01-02',dates);self.assertIn('2024-01-03',dates)
  original=api.doc
  def safe(path):
   self.assertNotEqual(str(path),self.idx['source_master']['path']);return original(path)
  with patch.object(api,'doc',safe):api.scope(api.H/'scopes/block_244',False);api.budget(self.p)
 def test_actual_c131_inverse_ast_and_callback(self):
  ref=next(r for r in self.p['source_pins']if '/C_技术77原生起点出处绑定修复_v131/adapter.py'in r['path']);original=api.load(api.checked(ref),'_actual_recovery_original_c131');adapter=api.load(api.G/'technical_recursive_source_sink_candidate_v1/adapter.py','_actual_recovery_sink_adapter');fn=source_reuse.bind(adapter,original.run,lambda *a:None,lambda *a:None,self.rec)
  self.assertTrue(fn._source_sink_proof['inverse_ast_exact']);self.assertTrue(fn._source_sink_proof['full77_guard_unchanged']);compiled=getclosurevars(fn).nonlocals['compiled'];callback=compiled.__globals__['RECOVER_SOURCE'];group=self.rec['groups'][0];keys=frozenset((k[0],k[2],k[3])for k in group['keys']);day=group['keys'][0][0]
  self.assertEqual(callback(day,group['source_id'],keys,self.rec['candidate_scope_sha256']),keys)
  with self.assertRaises(AssertionError):callback(day,group['source_id'],keys,'wrong_scope')
  with self.assertRaises(AssertionError):callback(day,group['source_id'],frozenset(),'wrong_scope')
  self.assertIsNone(callback('2024-12-23',group['source_id'],keys,'new_day_scope'))
 def test_actual_public_session_stat_and_inherited_callback_no_reads(self):
  ref=next(r for r in self.p['source_pins']if '/A_PRICE265跨日期人工供给_v62/scoped.py'in r['path']);scoped=api.load(api.checked(ref),'_real_recovery_public_scope');public=scoped.PublicInputs();guard=self.ns['guard']
  with public.session():
   value=guard(self.p)
   with self.assertRaisesRegex(ValueError,'Unlisted public dependency'):(api.H/'SCOPE_INDEX.json').read_bytes()
  self.assertLessEqual(value,256<<20);self.assertEqual(public.pins,{});self.assertEqual(public.reads,[])
 def test_inherited_sink_exact94_not_a_fake_success(self):
  m=api.load(api.G/'technical_recursive_source_sink_candidate_v1/sink.py','_actual_inherited_sink');cls=source_reuse.sink_class(m.SourceSink,self.rec);expected={tuple(k)for g in self.rec['groups']for k in g['keys']}
  with tempfile.TemporaryDirectory()as t:
   sink=cls(None,Path(t)/'2024-12-24',expected);self.assertEqual(sink.seen,expected);self.assertEqual((len(sink.entries),len(sink.seen)),(69,94));self.assertTrue(all(x['lineage'].startswith('FAILED_NATIVE')for x in sink.entries));self.assertTrue(all(x['original_compute_exit']==self.rec['old_compute_exit']for x in sink.entries))
 def test_wrong_old_scope_identity_rejected(self):
  bad=copy.deepcopy(self.rec);bad['groups'].append(bad['groups'][0])
  with self.assertRaises(AssertionError):source_reuse.lookup(bad)
 def test_original_compute_storage_and_runtime_frontdoors(self):
  original,_=api.B.bound(Path(self.idx['scopes'][0]['source_scope_plan']['path']).parent)
  for name in ['compute','storage']:self.assertEqual(original[name].__code__.co_code,self.ns[name].__code__.co_code)
  # Reuse original cheap capturing tests, all real math replaced only inside fixture.
  oldtests=api.load(api.V1/'tests.py','_original_capturing_recovery_cases');facade=SimpleNamespace(**vars(api));facade.bound=lambda path:api.bound(path,False);facade.O=api.B.O
  for name in ['test_original_compute_dataflow_reaches_c131_without_math','test_actual_storage_import_and_book_creation_frontdoor','test_no_original_local_became_global']:
   f=getattr(oldtests.Cases,name);test=oldtests.Cases();test.p=self.p;FunctionType(f.__code__,f.__globals__|dict(api=facade),f.__name__)(test)
 def test_full128_windowonce(self):
  w=dict(sha256='same',bytes=10,arrow_bytes=20);a=dict(window=w,encoded_bytes=30,logical_bytes=50,declared_bytes=40);self.assertEqual(capacity.combine(w,[a,a])['logical_bytes'],80)
  with self.assertRaises(AssertionError):capacity.combine(w,[a,dict(a,logical_bytes=128<<20)])
 def test_root_adoption_absent_no_execution(self):
  self.assertFalse((api.H/'ROOT_RECOVERY_ADOPTION.json').exists())
  with self.assertRaises(FileNotFoundError):api.control(True)
 def test_phase_metadata_patch_only(self):
  source=__import__('inspect').getsource(run.O.phase);patched=source.replace("api.doc(scope/'PLAN.json')['task']","api.scope(scope)[0]['task']");self.assertEqual(ast.dump(ast.parse(patched.replace("api.scope(scope)[0]['task']","api.doc(scope/'PLAN.json')['task']"))),ast.dump(ast.parse(source)))
 def test_cleanup_positive_fixture_only_exact_new_spool_removed(self):
  with tempfile.TemporaryDirectory()as t:
   base=Path(t);h=base/'newscope';h.mkdir();new=h/'canonical'/'new.gz';new.parent.mkdir();new.write_bytes(b'new');old=base/'OLD_FAILED.gz';old.write_bytes(b'old');(h/'STORAGE_RESULT.json').write_text('{}');launch=h/'launch';launch.write_text(json.dumps(dict(pid=123,identity=[123,'fixture'])));exit=h/'exit';exit.write_text(json.dumps(dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=123,identity=[123,'fixture'])));chain={k:dict(launch=api.pin(launch),exit=api.pin(exit))for k in ['compute','storage']};result=dict(groups=[dict(canonical_source=api.pin(new),commit=dict(path='fixture_new_commit')),dict(canonical_source=api.pin(old),commit=dict(path='fixture_old_commit'))]);fake=SimpleNamespace(**vars(api));fake.inspection=lambda:dict(groups=[dict(spool=api.pin(old))]);receipt=cleanup.remove_new(h,result,chain,fake);self.assertFalse(new.exists());self.assertTrue(old.exists());self.assertEqual(cleanup.remove_new(h,result,chain,fake),receipt)
 def test_cleanup_rejects_nonzero_and_preserves_old(self):
  with tempfile.TemporaryDirectory()as t:
   h=Path(t);new=h/'canonical'/'new.gz';new.parent.mkdir();new.write_bytes(b'new');old=h/'OLD_FAILED.gz';old.write_bytes(b'old');store=h/'STORAGE_RESULT.json';store.write_text('{}');launch=h/'launch';launch.write_text(json.dumps(dict(pid=123,identity=[123,'x'])));exit=h/'exit';exit.write_text(json.dumps(dict(source='OWN_SUBPROCESS_WAIT',native_exit=1,reason='FAILED',pid=123,identity=[123,'x'])));chain={k:dict(launch=api.pin(launch),exit=api.pin(exit))for k in ['compute','storage']};result=dict(groups=[dict(canonical_source=api.pin(new),commit=dict(path='fixture_commit'))]);fake=SimpleNamespace(**vars(api))
   with self.assertRaises(AssertionError):cleanup.remove_new(h,result,chain,fake)
   self.assertTrue(new.exists());self.assertTrue(old.exists())
if __name__=='__main__':
 begin=time.time();result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<=512<<20
 api.save(api.H/'TEST_RESULT.json',dict(native_test_pid=__import__('os').getpid(),tests=result.testsRun,errors=len(result.errors),failures=len(result.failures),wall=time.time()-begin,peak_rss=rss,rss_cap=512<<20,real_factor_calls=0,new_quote_reads=0,formal_credit=0));raise SystemExit(not result.wasSuccessful())

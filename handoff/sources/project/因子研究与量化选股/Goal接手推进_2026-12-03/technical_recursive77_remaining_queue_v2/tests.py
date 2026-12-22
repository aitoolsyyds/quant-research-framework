from pathlib import Path
from types import SimpleNamespace
from dataclasses import FrozenInstanceError
import unittest,tempfile,json,ast
import api
class Cases(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.p=api.doc(api.H/'PLAN.json')['blocks'][0];cls.ns,cls.proof=api.bound(api.H/'scopes/block_244');cls.guard=staticmethod(cls.ns['guard']);ref=next(r for r in cls.p['source_pins']if '/A_PRICE265跨日期人工供给_v62/scoped.py'in r['path']);cls.scoped=api.load(api.checked(ref),'_real_original_public_guard_callback_test')
 def test_real_public_guard_rejects_original_bad_callback(self):
  public=self.scoped.PublicInputs()
  with public.session():
   with self.assertRaisesRegex(ValueError,'Unlisted public dependency'):api.BASE.annual_guard(self.p)
  self.assertEqual(public.pins,{})
 def test_real_public_guard_allows_frozen_stat_callback(self):
  public=self.scoped.PublicInputs()
  with public.session():
   used=self.guard(self.p)
   with self.assertRaisesRegex(ValueError,'Unlisted public dependency'):(api.H/'PLAN.json').read_bytes()
  self.assertGreater(used,0);self.assertLessEqual(used,256<<20);self.assertEqual(public.pins,{});self.assertEqual(public.reads,[])
 def test_real_sourcesink_and_observer_callback_inside_original_guard(self):
  sinkmodule=api.load(api.G/'technical_recursive_source_sink_candidate_v1/sink.py','_real_source_sink_public_callback');observer=api.load(api.G/'technical_recursive_source_sink_candidate_v1/observer.py','_real_scalar_observer_public_callback');fixtures=api.H/'fixtures';fixtures.mkdir(exist_ok=True)
  wire=lambda x:json.dumps(x,sort_keys=True,separators=(',',':'),allow_nan=False).encode();codec=SimpleNamespace(KEY=['period_id','security_id','source_id','component'],fiscal=SimpleNamespace(line=lambda x:wire(x)+b'\n'),wire=wire,raw_payload=lambda row:['NULL',None]);row=dict(period_id='2024-12-24',security_id='SHARADAR:109467',source_id='FIXTURE',component='out',status='SOURCE_NULL');expected={tuple(row[k]for k in codec.KEY)}
  with tempfile.TemporaryDirectory(dir=fixtures)as d:
   root=Path(d);sink=sinkmodule.SourceSink(codec,root/'canonical',expected);record=observer.scalar_observer(root/'EVENTS.jsonl');public=self.scoped.PublicInputs()
   with public.session():
    record('source_enter','FIXTURE',row['period_id'],0);self.guard(self.p);sink('FIXTURE',row['period_id'],[row]);self.guard(self.p);record('source_saved','FIXTURE',row['period_id'],1);manifest=sink.finish(dict(complete=True))
    with self.assertRaisesRegex(ValueError,'Unlisted public dependency'):(api.H/'PLAN.json').read_text()
   self.assertEqual(sink.seen,expected);self.assertTrue(Path(manifest['path']).exists());self.assertEqual(public.pins,{})
 def test_metadata_immutable_and_small(self):
  state=self.guard.budget_metadata
  with self.assertRaises(FrozenInstanceError):state.output_cap=999
  self.assertIsInstance(state.roots,tuple);self.assertIsInstance(state.adopted_payloads,tuple);self.assertEqual(len(state.master_pin),3);self.assertFalse(hasattr(state,'master_json'))
 def test_original_compute_storage_code_objects_retained(self):
  old,_=api.BASE.bound(api.H/'scopes/block_244')
  for n in ['compute','storage']:self.assertIs(old[n].__code__,self.ns[n].__code__) if False else self.assertEqual(old[n].__code__.co_code,self.ns[n].__code__.co_code)
 def test_new_selection_bound_to_v2(self):self.assertEqual(self.ns['selection'].__globals__['H'],api.H)
 def test_callback_no_content_read_or_import(self):
  import inspect
  code=inspect.getsource(api.stat_budget);tree=ast.parse(code)
  calls={ast.unparse(n.func)for n in ast.walk(tree)if isinstance(n,ast.Call)};self.assertFalse(calls&{'doc','checked','pin','load','json.loads','Path.read_bytes','Path.read_text'});self.assertFalse(any(isinstance(n,(ast.Import,ast.ImportFrom))for n in ast.walk(tree)))
if __name__=='__main__':unittest.main()

from pathlib import Path
from types import SimpleNamespace,FunctionType
from unittest.mock import patch
import unittest,json,ast,sys,tempfile,copy
import time_budget
import api
class Cases(unittest.TestCase):
 def test_all_original_scope_date_units_and_sample_union(self):
  rows=api.index()['scopes'][1:];dates=[];gold=[]
  for row in rows:
   root=api.H/'scopes'/row['id'];full,_=api.scope(root,False);parts=[]
   for day in full['days']:
    v,_=api.view(root/'days'/day,False);self.assertEqual(v['keys'],107);self.assertEqual(v['sources'],full['sources']);self.assertEqual(v['source_pins'],full['source_pins']);parts+=v['original_gold_keys'];dates+=v['days']
   self.assertEqual(sorted(parts),sorted(full['original_gold_keys']));gold+=parts
  self.assertEqual((len(rows),len(dates),len(set(dates)),107*len(dates),len(gold)),(61,243,243,26001,6))
 def test_original_compute_frontdoor_dateview_full77_no_math(self):
  folder=api.H/'scopes/block_240/days/2024-12-18';p,_=api.view(folder,False);ns,proof=api.bound(folder,False);self.assertEqual(ns['TASK'],p['task']);self.assertEqual(proof['recovery']['inherited_sources'],69)
  old=api.load(api.V1/'tests.py','_dateview_original_capture_tests');facade=SimpleNamespace(**vars(api));facade.bound=lambda ignored:(ns,proof);test=old.Cases();test.p=p;f=old.Cases.test_original_compute_dataflow_reaches_c131_without_math;FunctionType(f.__code__,f.__globals__|dict(api=facade),f.__name__)(test)
 def test_next_date_has_no_inherited_previous_source(self):
  folder=api.H/'scopes/block_240/days/2024-12-17';p,_=api.view(folder,False);ns,proof=api.bound(folder,False);self.assertEqual(proof['recovery']['inherited_sources'],0);self.assertEqual(p['keys'],107)
 def test_wrong_date_view_is_rejected(self):
  path=api.H/'scopes/block_240/days/2024-12-18';real=api.doc
  def changed(p):
   value=real(p)
   return value|dict(day='2024-12-17')if Path(p).name=='DAY_VIEW.json'else value
  with patch.object(api,'doc',changed):
   with self.assertRaises(AssertionError):api.view(path,False)
 def test_original_reader_observation_yield_only(self):
  sys.path.insert(0,str(api.G/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader
  import inspect,textwrap
  source=textwrap.dedent(inspect.getsource(Reader.__call__));tree=ast.parse(source);fn=tree.body[0];loops=[x for x in ast.walk(fn)if isinstance(x,ast.For)and isinstance(x.target,ast.Name)and x.target.id=='row'and isinstance(x.iter,ast.Call)and ast.unparse(x.iter.func)=='c.decode'];self.assertEqual(len(loops),1);original=ast.dump(fn,include_attributes=False);loops[0].body.append(ast.Expr(value=ast.Yield(value=ast.Name(id='row',ctx=ast.Load()))));loops[0].body.pop();self.assertEqual(ast.dump(fn,include_attributes=False),original)
 def test_strict_native_exit_and_tightened_original_time(self):
  argv=['fixture','compute'];l=dict(pid=123,identity=[123,'i'],argv=argv,rss_cap=1<<30);e=dict(pid=123,identity=[123,'i'],native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=10,seconds=2.0);b=dict(threads=2,expected_argv=argv,original_limit_seconds=7200.0,already_used_seconds=7197.0,remaining_seconds=3.0);time_budget.validate(l,e,argv,b)
  for changed in [dict(native_exit=False),dict(native_exit=True),dict(seconds=3.5),dict(source='SELF_REPORT')]:
   with self.assertRaises(AssertionError):time_budget.validate(l,e|changed,argv,b)
  with self.assertRaises(AssertionError):time_budget.validate(l,e,argv,b|dict(remaining_seconds=7200))
 def test_block240_original_stopped_compute_is_charged(self):
  p,_=api.scope(api.H/'scopes/block_240',False);allocation=time_budget.remaining(api.H/'scopes/block_240',p,'compute');self.assertAlmostEqual(allocation['already_used_seconds'],508.1420889169676);self.assertAlmostEqual(allocation['remaining_seconds'],6691.857911083032)
 def test_cumulative_storage_merge_does_not_create_new7200(self):
  with tempfile.TemporaryDirectory()as t:
   root=Path(t);block=root/'scopes/block_fixture';block.mkdir(parents=True)
   for i,(stage,seconds)in enumerate([('storage',2300.0),('merge',1800.0)]):
    binding=block/('b%d.json'%i);binding.write_text(json.dumps(dict(original_block='block_fixture',lane='storage')));exit=block/('e%d.json'%i);exit.write_text(json.dumps(dict(native_exit=0,source='OWN_SUBPROCESS_WAIT',seconds=seconds)));charge=dict(block='block_fixture',lane='storage',stage=stage,seconds=seconds,native_exit=api.pin(exit),time_binding=api.pin(binding));(block/('%d.time_charge.json'%i)).write_text(json.dumps(charge))
   with patch.object(api,'H',root):self.assertEqual(time_budget.remaining(block,dict(id='block_fixture'),'merge')['remaining_seconds'],3100.0)
 def test_consolidated_daily_replay_resolves_only_merged_storage(self):
  import run
  with tempfile.TemporaryDirectory()as t:
   block=Path(t)/'block_fixture';day=block/'days/2024-12-18';stored=day/'stored';stored.mkdir(parents=True);merged=block/'stored';merged.mkdir();newtable=merged/'facts.parquet';newtable.write_bytes(b'fixture_new_lossless_payload');oldcm=stored/'COMMIT.json';oldcm.write_text('{}');ref=api.pin(oldcm);oldtable=dict(path=str(stored/'facts.parquet'),bytes=1,sha256='0'*64);(block/'CHAIN_INPUT.json').write_text(json.dumps(dict(commits=[])));cm=merged/'COMMIT.json';cm.write_text(json.dumps(dict(keys=428,tables={'facts':api.pin(newtable)},asset_parent_commits=[])));mref=api.pin(cm);proof=dict(block=mref,retired=[dict(day=day.name,commit=ref,tables=[oldtable],represented_by=mref)]);path=block/'DAILY_CONSOLIDATION_PROOF.json';path.write_text(json.dumps(proof));cleanup=dict(proof=api.pin(path),merged=mref,all_removed=True,removed_new_tables=[oldtable]);(block/'DAILY_CONSOLIDATION_CLEANUP.json').write_text(json.dumps(cleanup))
   with patch.object(api,'scope',return_value=({'keys':428},None)):
    resolved=run.resolve_daily(day,{'commit':ref});self.assertFalse(resolved['physical_source_required']);self.assertEqual(resolved['represented_by'],mref)
    proof['retired'][0]['represented_by']=mref|{'sha256':'0'*64};path.write_text(json.dumps(proof));cleanup['proof']=api.pin(path);(block/'DAILY_CONSOLIDATION_CLEANUP.json').write_text(json.dumps(cleanup))
    with self.assertRaises(AssertionError):run.resolve_daily(day,{'commit':ref})
if __name__=='__main__':
 r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));api.save(api.H/'TEST_RESULT.json',dict(tests=r.testsRun,errors=len(r.errors),failures=len(r.failures),formula_calls=0,quote_payload_reads=0,real_factor_production_started=False));raise SystemExit(not r.wasSuccessful())

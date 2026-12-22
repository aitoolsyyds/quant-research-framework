from pathlib import Path
from types import SimpleNamespace
from contextlib import contextmanager
from unittest.mock import patch
import tempfile,unittest,ast,json
import api,capacity
class CapturedC131(Exception):pass
class CapturedColdSource(Exception):pass
class Cases(unittest.TestCase):
 def setUp(self):self.master=api.doc(api.H/'PLAN.json');self.p=self.master['blocks'][0]
 def test_full_metadata_disjoint_axis(self):
  blocks=self.master['blocks'];dates=[d for p in blocks for d in p['days']];self.assertEqual(len(blocks),62);self.assertEqual(len(dates),len(set(dates)));self.assertEqual(len(dates),247);self.assertEqual(sum(p['keys']for p in blocks),26429);self.assertEqual(sum(len(p['original_gold_keys'])for p in blocks),6);self.assertEqual(self.p['keys'],428);self.assertNotIn('2024-01-02',dates);self.assertIn('2024-01-03',dates)
 def test_finite_recursive_original_union(self):
  for p in self.master['blocks']:
   f=api.doc(api.FINITE/'scopes'/p['id']/'PLAN.json');self.assertFalse(set(f['sources'])&set(p['sources']));self.assertEqual(len(set(f['sources'])|set(p['sources'])),265)
 def test_original_math_bindings_all62(self):
  for p in self.master['blocks']:
   ns,proof=api.bound(api.H/'scopes'/p['id']);self.assertTrue(all(x['reverse_AST_exact']and x['numerical_sink_book_calls_exact']for x in proof.values()))
 def test_actual_metadata_and_modules(self):
  qa=api.load(api.G/'technical_27_2024_firstblock_qa_v1/qa.py','_real_recursive_metadata_frontdoor');entry,compact,base,core,c,catalog,checker,proof=qa.metadata_dependencies();self.assertTrue(proof['runtime_not_called']);self.assertTrue(callable(core.validate_rows));self.assertTrue(callable(checker.check_result_certificate));self.assertTrue(callable(api.load(api.G/'technical_recursive_source_sink_candidate_v1/sink.py','_real_source_sink_module_frontdoor').SourceSink))
 def test_original_compute_dataflow_reaches_c131_without_math(self):
  p=self.p;ns,_=api.bound(api.H/'scopes'/p['id']);seen=[]
  req=api.doc(Path(next(r['path']for r in p['source_pins']if r['path'].endswith('/ns1/requests/109467.json'))));catalog=api.doc(Path(req['component_catalog']['path']));original_load=ns['load'];current=[]
  class Pool:
   counts={};trajectories={}
   def require_scope(self,s):seen.append('require_scope')
  @contextmanager
  def using(*a):seen.append('pool');yield Pool()
  annual=SimpleNamespace(PROFILE='original',MATCH=SimpleNamespace(candidate=SimpleNamespace(endpoint_scope=lambda *a:'scope',using_reuse=using)),PRODUCER=SimpleNamespace(clip=lambda *a:('view','slots','visible','opens'),recursive_dispatch=lambda b:'original_c131',STC_PROFILE='original_stc'))
  instance=SimpleNamespace(origin='REAL',origin_prefix='B54_REAL_',prepare=lambda *a:None,engine=SimpleNamespace(seeds=dict.fromkeys(p['sources'])))
  rt=(None,None,instance,SimpleNamespace(cache_rows=lambda *a,**k:('obs','opening')),None,p['sources']);base=SimpleNamespace(runtime=lambda r:(seen.append('runtime')or 'batch',SimpleNamespace(),rt,'frame'))
  context=(None,None,annual,base,req,dict(appointments=dict.fromkeys(p['days'],'appointment')),None,{109467:['2024-12-31']},None,None,catalog,[{'date':'1997-12-31'}],None,'boundary','windows')
  def capturing_bind(original,sink,observer):
   self.assertEqual(original,'original_c131')
   def run(*args,**kwargs):
    self.assertEqual(args[7],p['sources']);self.assertEqual(kwargs['stc_profile'],'original_stc');seen.append('c131');raise CapturedC131
   return run
  def loader(path,name):
   if str(path).endswith('technical_finite_first8_preparation_v1/recover.py'):return SimpleNamespace(context=lambda:context)
   if str(path).endswith('source_sink_candidate_v1/observer.py'):return SimpleNamespace(scalar_observer=lambda path:lambda *a:None)
   if str(path).endswith('source_sink_candidate_v1/adapter.py'):return SimpleNamespace(bind=capturing_bind)
   return original_load(path,name)
  with tempfile.TemporaryDirectory()as tmp:
   ns['H']=Path(tmp).resolve();ns['load']=loader;ns['guard']=lambda p:0;ns['selection']=lambda *a:None
   with self.assertRaises(CapturedC131):ns['compute'](p)
  self.assertEqual(seen,['runtime','pool','require_scope','c131'])
 def test_actual_storage_import_and_book_creation_frontdoor(self):
  ns,_=api.bound(api.H/'scopes'/self.p['id']);qa=api.load(api.G/'technical_27_2024_firstblock_qa_v1/qa.py','_actual_cold_frontdoor_metadata');deps=list(qa.metadata_dependencies());real=deps[4]
  class CodecProxy:
   def __getattr__(self,n):return getattr(real,n)
   def table_from_pin(self,*a):return None
   def Window(self,*a):return SimpleNamespace(arrow_bytes=0)
  deps[4]=CodecProxy();original_load=ns['load']
  def loader(path,name):return SimpleNamespace(metadata_dependencies=lambda:tuple(deps))if str(path).endswith('/technical_27_2024_firstblock_qa_v1/qa.py')else original_load(path,name)
  def doc(path):
   name=Path(path).name
   if name=='compute.launch.json':return dict(pid=999999999,identity=[999999999,'fixture'])
   if name=='compute.exit.json':return dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=999999999,identity=[999999999,'fixture'],peak_sampled_rss=0)
   if name=='NUMERICAL_RESULT.json':return dict(pid=999999999,days=[dict(receipt={'path':'CAPTURE_DAY'})])
   if name=='CAPTURE_DAY':raise CapturedColdSource
   return api.doc(path)
  with tempfile.TemporaryDirectory()as tmp:
   ns.update(H=Path(tmp).resolve(),selection=lambda *a:None,guard=lambda p:0,load=loader,doc=doc,checked=lambda r:Path(r['path']))
   with self.assertRaises(CapturedColdSource):ns['storage'](self.p)
   self.assertTrue((Path(tmp)/'stored').is_dir())
 def test_actual_frozen_c131_sink_adapter_import_and_bind(self):
  ref=next(r for r in self.p['source_pins']if '/C_技术77原生起点出处绑定修复_v131/adapter.py'in r['path']);original=api.load(api.checked(ref),'_actual_c131_original_bind_fixture');adapter=api.load(api.G/'technical_recursive_source_sink_candidate_v1/adapter.py','_actual_sink_adapter_bind_fixture');fn=adapter.bind(original.run,lambda *a:None);self.assertTrue(fn._source_sink_proof['inverse_ast_exact']);self.assertTrue(fn._source_sink_proof['full77_guard_unchanged'])
 def test_no_original_local_became_global(self):
  ns,_=api.bound(api.H/'scopes'/self.p['id'])
  for name in ['compute','storage']:
   old=getattr(api.O,name).__code__;new=ns[name].__code__;self.assertEqual((set(old.co_varnames)|set(old.co_cellvars))&(set(new.co_names)-(set(new.co_varnames)|set(new.co_cellvars))),set())
 def test_window_once_and_aggregate_overflow(self):
  w=dict(sha256='same',bytes=10,arrow_bytes=20);a=dict(window=w,encoded_bytes=30,logical_bytes=50,declared_bytes=40);r=capacity.combine(w,[a,a]);self.assertEqual(r['encoded_bytes'],70);self.assertEqual(r['logical_bytes'],80);self.assertEqual(r['declared_bytes'],60)
  bad=dict(a,logical_bytes=128<<20)
  with self.assertRaises(AssertionError):capacity.combine(w,[bad,a])
 def test_block0_inherited_axis(self):
  p=self.master['blocks'][-1];self.assertEqual(p['offset'],0);self.assertEqual(p['keys']+209*len(p['finite_days'])+209+107+209,1264)
if __name__=='__main__':unittest.main()

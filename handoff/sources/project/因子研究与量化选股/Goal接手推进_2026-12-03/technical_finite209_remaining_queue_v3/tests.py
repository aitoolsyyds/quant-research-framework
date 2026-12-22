from pathlib import Path
from types import SimpleNamespace,FunctionType
from unittest.mock import patch
import ast,unittest,json
import api
class ReachedNativePrefix(Exception):pass

def fixture(ns):
 calls=[]
 class Prefix:
  def __init__(self,*a):calls.append(('prefix',a))
  def rows(self,*a):calls.append(('rows',a));raise ReachedNativePrefix
 def evaluate(*args):return []
 instance=SimpleNamespace(origin='REAL',origin_prefix='B54_REAL_',engine=SimpleNamespace(_evaluate=evaluate))
 cache=SimpleNamespace(cache_rows=lambda *a,**k:('observations','opening'));rt=(None,None,instance,cache)
 batch=SimpleNamespace(NativePrefix=Prefix);codec=SimpleNamespace();base=SimpleNamespace(runtime=lambda r:(batch,codec,rt,'frame'))
 annual=SimpleNamespace(PRODUCER=SimpleNamespace(clip=lambda *a:('view',[1],['v'],['o'])))
 plan=dict(day='2024-12-24',sources=['DUMMY']);req=dict(snapshot='B54_REAL_TEST',calendar=dict(sha256='clock'),native_index=dict(sha256='index'),input_manifest_sha256='input',output_cap=256<<20,arrow_cap=128<<20,disk_reserve=0)
 values=(plan,None,annual,base,req,dict(appointments={}),None,{109467:['2024-12-24']},batch,SimpleNamespace(room=lambda *a:None),{},[{'date':'2024-12-24'}],None,'boundary','windows')
 ns.update(context=lambda:values,doc=lambda p:dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=42)if str(p).endswith('prepare.exit.json')else dict(pid=42,components=209),SHARED_RUNTIME=(batch,codec,rt,'frame',dict(origin='REAL'),'observations','opening'))
 observe=SimpleNamespace(Monitor=lambda *a,**k:SimpleNamespace(event=lambda *a:None),current_rss=lambda:0)
 return values,calls,observe

class Cases(unittest.TestCase):
 def setUp(self):self.scope=api.HERE/'scopes/block_244'
 def test_all_original_locals_closed(self):
  ns,_=api.bound(self.scope);original=api.module(api.TEMPLATE,'_original_local_audit');a=original.compute.__code__;b=ns['compute'].__code__;locals0=set(a.co_varnames)|set(a.co_cellvars);global_after=set(b.co_names)-(set(b.co_varnames)|set(b.co_cellvars));self.assertEqual(locals0&global_after,set());self.assertIn('api',b.co_varnames+b.co_cellvars)
 def test_v2_regression_reproduced_before_native(self):
  ns,_=api.OLD.bound(self.scope);v,c,o=fixture(ns)
  with patch.dict('sys.modules',{'observe':o}):
   with self.assertRaisesRegex(NameError,'api'):ns['compute']()
  self.assertEqual(c,[])
 def test_real_private_day_frontdoor_reaches_native_call(self):
  ns,_=api.bound(self.scope);v,c,o=fixture(ns)
  with patch.dict('sys.modules',{'observe':o}):
   with self.assertRaises(ReachedNativePrefix):ns['compute']()
  self.assertEqual([x[0]for x in c],['prefix','rows'])
 def test_real_outer_compute_frontdoor_with_capturing_native(self):
  ns,_=api.bound(self.scope);v,c,o=fixture(ns);old=api.module(api.V2/'recover.py','_old_outer_compute_fixture');plan=dict(pending_days=['2024-12-24'],sample_keys={'2024-12-24':[]},new_finite_keys=209)
  fake=SimpleNamespace(phase_evidence=lambda *a:None,bound=lambda *a:(ns,{}),HERE=api.HERE)
  f=FunctionType(old.compute.__code__,vars(old)|dict(api=fake,HERE=self.scope,scope_plan=lambda:plan),old.compute.__name__,old.compute.__defaults__,old.compute.__closure__)
  with patch.dict('sys.modules',{'observe':o}):
   with self.assertRaises(ReachedNativePrefix):f()
  self.assertEqual([x[0]for x in c],['prefix','rows'])
 def test_original_prepare_owner_reused(self):
  r=api.phase_evidence(self.scope,'prepare','PREPARED.json');self.assertIn('technical_finite209_remaining_queue_v2',r['exit']['path']);self.assertFalse((self.scope/'native').exists())
 def test_all62_bind_static_no_context(self):
  p=api.control_checks()
  for block in p['blocks']:
   ns,_=api.bound(api.HERE/'scopes'/block['id']);self.assertIn('api',ns['compute'].__code__.co_varnames+ns['compute'].__code__.co_cellvars)
if __name__=='__main__':unittest.main()

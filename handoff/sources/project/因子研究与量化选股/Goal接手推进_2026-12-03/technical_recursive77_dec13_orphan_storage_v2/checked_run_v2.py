from pathlib import Path
from types import FunctionType
from unittest.mock import patch
import importlib.util,sys,json,unittest
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_checked_orphan_run',H/'run.py');O=importlib.util.module_from_spec(s);sys.modules[s.name]=O;s.loader.exec_module(O)
EXPECTED=(H.parent/'technical_recursive77_block_queue_v1').resolve()
def validate_binding(api,scope,p,kind):
 assert api.H==EXPECTED and api.H.resolve()==EXPECTED,'EXACT_ORIGINAL_Q_TIME_OWNER_REQUIRED'
 assert p['id']=='block_240'and scope==H/'scopes/block_240'and kind=='merge','EXACT_ORPHAN_MERGE_SCOPE_ONLY'
 assert (api.H/'scopes/block_240/days/2024-12-18/native/recursive77.109467.block_240.20241218/storage.time_charge.json').is_file(),'PRIOR_NATIVE_CHARGE_REQUIRED'
def remaining(scope,p,kind):
 validate_binding(O.B,scope,p,kind);r=O.remaining(scope,p,kind);assert r['lane']=='storage'and r['already_used_seconds']+1e-6>=209.168957083137,'PRIOR_STORAGE_CHARGES_CANNOT_VANISH';return r
class Tests(unittest.TestCase):
 def test_exact_binding_has_real_debit(self):
  p,_=O.B.scope(O.R.OLD,False);r=remaining(H/'scopes/block_240',p,'merge');self.assertAlmostEqual(r['remaining_seconds'],6990.831042916863,places=5)
 def test_wrong_owner_or_scope_rejected(self):
  p,_=O.B.scope(O.R.OLD,False)
  with patch.object(O.B,'H',H):
   with self.assertRaises(AssertionError):remaining(H/'scopes/block_240',p,'merge')
  for scope,plan,kind in [(H/'scopes/block_236',p,'merge'),(H/'scopes/block_240',p|{'id':'block_236'},'merge'),(H/'scopes/block_240',p,'compute')]:
   with self.assertRaises(AssertionError):remaining(scope,plan,kind)
def main():
 result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Tests));O.B.save(H/'BINDING_TEST_RESULT_V2.json',dict(tests=result.testsRun,errors=len(result.errors),failures=len(result.failures),formula_calls=0));assert result.wasSuccessful()
 O.private=FunctionType(O.M.phase.__code__,O.private.__globals__|dict(time_budget=type('CheckedTime',(),dict(remaining=staticmethod(remaining),number=staticmethod(O.T.number)))()),O.M.phase.__name__)
 O.main()
if __name__=='__main__':main()

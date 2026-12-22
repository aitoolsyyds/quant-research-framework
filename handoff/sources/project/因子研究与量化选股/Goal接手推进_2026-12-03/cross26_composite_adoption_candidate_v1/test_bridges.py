import unittest,json,copy,ast
import formal as F
class OriginalPost(unittest.TestCase):
 def fixture(self,samples=7):
  root={'keys':5,'states':{'HELD':5}};record={'task':'cross26.37.2011','root_document':root,'evidence':{'path':'ARTIFICIAL_ROOT','bytes':1,'sha256':'fixture'},'prespecified_cases':samples};state={'raw':{F.L.PROGRESS:json.dumps({}).encode(),F.L.EVENTS:b'',F.L.INDEX:b'unchanged-fiscal'}};return record,state
 def test_original_sample_count_parameter_not312(self):
  r,s=self.fixture();added,after=F.changes(None,s,[r]);axis=json.loads(after[F.L.PROGRESS])[F.AXIS];event=json.loads(after[F.L.EVENTS]);self.assertEqual(added,[r['task']]);self.assertEqual(axis['prespecified_state_cases'],7);self.assertEqual(event['samples'],7);self.assertEqual(after[F.L.INDEX],s['raw'][F.L.INDEX])
 def test_original_exact_idempotence(self):
  r,s=self.fixture();_,after=F.changes(None,s,[r]);self.assertEqual(F.changes(None,{'raw':after},[r]),([],{}))
 def test_original_evidence_drift_rejects(self):
  r,s=self.fixture();_,after=F.changes(None,s,[r]);r=copy.deepcopy(r);r['evidence']['sha256']='changed'
  with self.assertRaises(AssertionError):F.changes(None,{'raw':after},[r])
 def test_no_root_no_ledger_plan(self):self.assertEqual(F.plan()['eligible'],[])
 def test_original_transaction_code_object(self):self.assertIs(F.post_for_controller.__code__,F.single.post_for_controller.__code__)
if __name__=='__main__':unittest.main()

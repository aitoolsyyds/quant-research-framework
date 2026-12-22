import unittest,copy
import handoff as H
class Cases(unittest.TestCase):
 def setUp(self):
  self.b,self.st,self.s,self.q=H.preflight();self.d=H.doc(self.b['root_dispatch'])
 def check(self):return H.owner_contract(self.b,self.st,self.s,self.q,self.d)
 def test_actual_binding(self):self.check()
 def test_wrong_identity(self):
  self.b=copy.deepcopy(self.b);self.b['owner']['identity']=[39874,'other']
  with self.assertRaises(ValueError):self.check()
 def test_wrong_scope_queue(self):
  self.b=copy.deepcopy(self.b);self.b['scope_queue']=self.b['selection']
  with self.assertRaises(ValueError):self.check()
 def test_wrong_argv(self):
  self.d=copy.deepcopy(self.d);self.d['argv'][-1]='other_selection_ref'
  with self.assertRaises(ValueError):self.check()
 def test_partial_selection(self):
  self.s=copy.deepcopy(self.s);self.s['allowed_segments']=self.s['allowed_segments'][:-1]
  with self.assertRaises(ValueError):self.check()
 def test_no_parent_zero_fabrication(self):
  terminal=dict(scope=H.B.SCOPE,validated_groups=[],whole_scope_collected=False,monolithic_compute_success_claimed=True,formal_credit=0)
  with self.assertRaises(ValueError):H.full_terminal(terminal,self.q,[])
 def test_real_started_schema_not_fabricated(self):self.assertEqual(set(self.st),{'pid','identity','selection','runtime_argv'})
if __name__=='__main__':unittest.main()

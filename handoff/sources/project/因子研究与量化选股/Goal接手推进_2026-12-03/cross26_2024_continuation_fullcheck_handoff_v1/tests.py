import unittest,copy
import handoff as H
class Cases(unittest.TestCase):
 def setUp(self):self.b,self.st,self.s,self.q=H.preflight();self.ob=H.doc(self.b['root_dispatch'])
 def check(self):return H.owner_contract(self.b,self.st,self.s,self.q,self.ob)
 def test_actual_new_owner(self):self.check()
 def test_old_owner_rejected(self):
  self.b=copy.deepcopy(self.b);self.b['owner']['pid']=1
  with self.assertRaises(ValueError):self.check()
 def test_wrong_recovery_argv(self):
  self.st=copy.deepcopy(self.st);self.st['runtime_argv'][3]='other.py'
  with self.assertRaises(ValueError):self.check()
 def test_partial_selection(self):
  self.s=copy.deepcopy(self.s);self.s['allowed_segments']=self.s['allowed_segments'][:-1]
  with self.assertRaises(ValueError):self.check()
 def test_process_observation_not_launch_receipt(self):self.assertEqual(self.ob['status'],'ACTUAL_PROCESS_PS_CWD_IDENTITY_OBSERVATION_NOT_NATIVE_LAUNCH_RECEIPT')
if __name__=='__main__':unittest.main()

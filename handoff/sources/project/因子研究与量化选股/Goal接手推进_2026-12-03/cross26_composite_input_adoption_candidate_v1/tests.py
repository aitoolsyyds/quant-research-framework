import unittest,copy
from unittest.mock import patch
import mapping as M
class Cases(unittest.TestCase):
 def test_old7_exact_metadata(self):
  for y in map(str,range(2013,2020)):self.assertEqual(M.admission(y)['kind'],'EXACT_OLD_SUCCESSFUL_INPUT_OWNER_NOT_OLD_QUEUE_SUCCESS')
 def test_2020_new_owner(self):
  d=M.admission('2020');self.assertTrue(d['expected_consumer_redirect_required']);self.assertFalse(d['old_partial_source_used'])
 def test_future_pending_no_fake_pin(self):
  d=M.admission('2023');self.assertEqual(d['status'],'PENDING_NEW_NATIVE_INPUT_NO_FAKE_HASH');self.assertNotIn('sha256',d)
 def test_wrong_year(self):
  with self.assertRaises(ValueError):M.admission('2024')
 def test_wrong2020_pid_rejected(self):
  old=M.doc
  def wrong(p):
   d=old(p)
   if str(p).endswith('prepare.exit.json'):d=copy.deepcopy(d);d['pid']=1
   return d
  with patch.object(M,'doc',side_effect=wrong):
   with self.assertRaisesRegex(ValueError,'EXACT_NEW2020_NATIVE_OWNER'):M.admitted2020()
if __name__=='__main__':unittest.main()

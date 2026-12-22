import unittest,copy
from unittest.mock import patch
import entry as E
class Cases(unittest.TestCase):
 def test_actual_metadata_pass(self):self.assertEqual(E.preflight()['shape'],[2737,504,5])
 def test_exact_output_only_edits(self):
  ns,edits=E.functions();self.assertEqual(len(edits),3);self.assertEqual([x[0]for x in edits],['prepare_inputs','verify_prepared','verify_prepared'])
 def test_no_factor(self):
  with self.assertRaises(ValueError):E.dispatch('compute',E.TASK)
 def test_no_fake_metadata_phase(self):
  with self.assertRaises(ValueError):E.dispatch('metadata',E.TASK)
 def test_wrong_task(self):
  with self.assertRaises(ValueError):E.dispatch('prepare','cross26.2020.bucket00.input')
 def test_partial_stat_drift_rejected(self):
  original=E.doc
  def changed(p):
   d=original(p)
   if p==E.H/'ORIGINAL_FAILURE_BINDING.json':d=copy.deepcopy(d);d['old_partial_stats'][0]['bytes']+=1
   return d
  with patch.object(E,'doc',side_effect=changed):
   with self.assertRaisesRegex(ValueError,'OLD_PARTIAL_PRESERVED'):E.verify()
if __name__=='__main__':unittest.main()

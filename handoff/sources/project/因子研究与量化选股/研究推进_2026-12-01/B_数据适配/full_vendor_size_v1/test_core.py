import unittest,numpy as np
from panel_core import latest_in_batch,carried_cells
class CoreTests(unittest.TestCase):
 def test_latest_ignores_input_order(self):
  pos=latest_in_batch(np.array([2,1,2,1]),np.array([12,9,15,10]),np.arange(4));self.assertEqual(pos.tolist(),[3,2])
 def test_duplicate_native_date_rejected(self):
  with self.assertRaises(ValueError):latest_in_batch(np.array([1,1]),np.array([10,10]),np.array([0,1]))
 def test_backward_only_no_future_fill(self):
  cells,has=carried_cells(np.array([-1,10,-1,20,-1,-1,11,-1]),np.array([0,0,0,1,1]),np.array([0,1,2,1,3]),4)
  self.assertEqual(has.tolist(),[False,True,True,False,True]);self.assertEqual(cells.tolist(),[0,1,1,4,6])
 def test_invalid_value_not_used_in_latest_choice(self):
  raw=np.array([100.,np.nan]);pos=latest_in_batch(np.array([0,0]),np.array([10,11]),np.array([1,2]));self.assertTrue(np.isnan(raw[pos[0]]))
if __name__=='__main__':unittest.main(verbosity=2)

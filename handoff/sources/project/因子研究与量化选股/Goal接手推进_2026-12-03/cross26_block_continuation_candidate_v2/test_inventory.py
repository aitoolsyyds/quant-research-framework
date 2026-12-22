import pathlib,tempfile,unittest,numpy as np
from pair_validation import inventory,pin
class Inventory(unittest.TestCase):
 def test_fullmask_observed_output_noncompression_preserves_original_loop(self):
  with tempfile.TemporaryDirectory() as tmp:
   p=pathlib.Path(tmp)/'mask.npz'; dates=np.array([f'2011-01-{i:02d}' for i in range(1,20)]);state=np.ones((19,2),dtype=np.int8);state[3,0]=0
   np.savez(p,native=np.array([64,65]),observations=dates,state=state)
   r={'scope':{'bucket':0},'input':{'output_mask':pin(p)}};blocks,total=inventory(r,[0,8,16]);self.assertEqual(total,18);self.assertNotIn('2011-01-04',blocks[0]);self.assertEqual(blocks[16],['2011-01-18','2011-01-19'])
if __name__=='__main__':unittest.main()

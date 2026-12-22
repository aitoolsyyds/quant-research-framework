import unittest
from execution import full_scope_output_budget
class AnnualBudget(unittest.TestCase):
 def test_strict_original_cap(self):
  r={'caps':{'output_bytes':256<<20}};self.assertEqual(full_scope_output_budget(r,[{'bytes':1},{'bytes':(256<<20)-2}])['compressed_bytes'],(256<<20)-1)
  for files in [[{'bytes':256<<20}],[{'bytes':(256<<20)+1}],[{'bytes':-1}]]:
   with self.assertRaises(ValueError):full_scope_output_budget(r,files)
 def test_no_increase_or_reset_per_segment(self):
  with self.assertRaises(ValueError):full_scope_output_budget({'caps':{'output_bytes':512<<20}},[{'bytes':1}])
  with self.assertRaises(ValueError):full_scope_output_budget({'caps':{'output_bytes':256<<20}},[{'bytes':140<<20},{'bytes':140<<20}])
if __name__=='__main__':unittest.main()

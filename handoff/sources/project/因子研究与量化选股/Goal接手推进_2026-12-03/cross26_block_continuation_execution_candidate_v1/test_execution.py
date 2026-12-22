import ast,pathlib,unittest,execution as E
class Entry(unittest.TestCase):
 def test_original_compare_no_projection(self):
  tree=ast.parse(pathlib.Path(E.__file__).read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='collect');s=ast.unparse(fn)
  self.assertIn('source_function',s);self.assertNotIn('partial_checker',s);self.assertNotIn('segment_compute',s)
 def test_native_categories_reject_missing_closure(self):
  with self.assertRaises(KeyError):E.context({})
 def test_original_real_mode(self):
  import json
  p=E.GOAL/'cross26_remaining_years_preparation_v1/2011/bucket_00/REQUEST.json';r=json.loads(p.read_text());self.assertEqual(r['mode'],'prepared_real');self.assertEqual(r['endpoint_block'],8)
if __name__=='__main__':unittest.main()

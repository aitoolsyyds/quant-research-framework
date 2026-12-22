import unittest,copy,ast
from pathlib import Path
import binding as B
class Cases(unittest.TestCase):
 def setUp(self):self.q=B.doc(B.pin(B.H/'plans/QUEUE.json'));self.ref=self.q['jobs'][0]['plan'];self.p=B.doc(self.ref)
 def test_plan_union(self):
  self.assertEqual(len(self.q['jobs']),16);self.assertEqual(sum(j['expected_keys']for j in self.q['jobs']),257842);self.assertEqual(sum(j['sample_count']for j in self.q['jobs']),312);self.assertEqual([i for j in self.q['jobs']for i in j['offsets']],list(range(0,252,8)))
 def test_original_function_objects(self):
  for f,o in [(B.segment,B.E.segment),(B.validate,B.P.validate),(B.collect,B.E.collect),(B.run_segments,B.C.run_segments),(B.R.output_contract,B.OR.output_contract),(B.R.collect_receipt,B.OR.collect_receipt)]:self.assertIs(f.__code__,o.__code__)
 def test_actual_private_receipt_frontdoor(self):self.assertEqual(B.R.segment_invocation(self.p,self.ref),self.p['execution_invocation']['expected_segment_argv'])
 def test_wrong_program_rejected(self):
  p=copy.deepcopy(self.p);p['execution_invocation']['program']=B.pin(B.V/'execution.py')
  with self.assertRaises(ValueError):B.R.segment_invocation(p,self.ref)
 def test_context_other_scope(self):
  p=copy.deepcopy(self.p);p['scope']['bucket']=1
  with self.assertRaises(ValueError):B.context(p)
 def test_job_other_year(self):
  with self.assertRaises(ValueError):B.job('cross26.00.2025')
 def test_real_loader_installs_role_without_quotes(self):
  original=B.source_module(B.E.PIPE/'other39_cross26/run.py','_metadata_role_probe2024')
  self.assertEqual(original.Market.__name__,'RoleMarket');self.assertEqual(original.Market.__mro__[1].__name__,'Market')
 def test_math_body_original(self):
  from adapter import segment_compute
  _,_,body=segment_compute(self.p['producer'],self.p['offsets']);tree=ast.parse(Path(self.p['producer']['path']).read_text());f=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='compute');loop=next(n for n in f.body if isinstance(n,ast.For)and ast.unparse(n.iter)=='range(0, len(output), chunk)');self.assertEqual(body,ast.dump(ast.Module(body=loop.body,type_ignores=[])))
if __name__=='__main__':unittest.main()

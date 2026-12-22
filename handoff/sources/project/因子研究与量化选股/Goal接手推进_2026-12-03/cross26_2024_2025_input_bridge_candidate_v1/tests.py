import unittest,tempfile,json
from pathlib import Path
import bridge as b
class Cases(unittest.TestCase):
 def receipt(self,change=None):
  with tempfile.TemporaryDirectory()as t:
   d=Path(t);l=dict(argv=['python','recover.py','prepare','exactscope'],pid=10,identity=[10,'start'],rss_cap=1<<30);e=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=10,identity=[10,'start'],peak_sampled_rss=100)
   if change:change(l,e)
   (d/'prepare.launch.json').write_text(json.dumps(l));(d/'prepare.exit.json').write_text(json.dumps(e))
   return b.native(d,'prepare',['python','recover.py','prepare','exactscope'],10)
 def test_exact_receipt(self):self.assertEqual(len(self.receipt()),2)
 def test_wrong_scope(self):
  with self.assertRaises(AssertionError):self.receipt(lambda l,e:l['argv'].__setitem__(-1,'another'))
 def test_pid_reuse(self):
  with self.assertRaises(AssertionError):self.receipt(lambda l,e:e.update(identity=[10,'otherstart']))
 def test_failure_preserved(self):
  with self.assertRaises(AssertionError):self.receipt(lambda l,e:e.update(native_exit=-15))
 def test_budget(self):
  with self.assertRaises(AssertionError):self.receipt(lambda l,e:l.update(rss_cap=2<<30))
 def test_dispatch_no_factor(self):
  with self.assertRaises(AssertionError):b.dispatch('compute',b.TASK)
 def test_dispatch_no_wrongyear(self):
  with self.assertRaises(AssertionError):b.dispatch('prepare','cross26.2024.bucket00.input')
if __name__=='__main__':unittest.main()

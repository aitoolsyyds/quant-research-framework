from pathlib import Path
import tempfile,threading,time,json,unittest
from unittest.mock import patch
import observer as O
import run as R
class Cases(unittest.TestCase):
 def path(self,root):
  p=Path(root)/'years/2013/native/cross26.2013.bucket00.input/prepare.exit.json';p.parent.mkdir(parents=True);return p
 def test_half_json_then_complete(self):
  with tempfile.TemporaryDirectory()as root:
   root=str(Path(root).resolve());p=self.path(root);p.write_text('{"native_exit":')
   def finish():time.sleep(.05);p.write_text('{"native_exit":0}')
   t=threading.Thread(target=finish);t.start()
   try:self.assertEqual(O.read(p,root),{'native_exit':0})
   finally:t.join()
 def test_transient_missing_then_present(self):
  with tempfile.TemporaryDirectory()as root:
   root=str(Path(root).resolve());p=self.path(root)
   def finish():time.sleep(.05);p.write_text('{}')
   t=threading.Thread(target=finish);t.start()
   try:self.assertEqual(O.read(p,root),{})
   finally:t.join()
 def test_persistent_bad_terminates(self):
  with tempfile.TemporaryDirectory()as root:
   root=str(Path(root).resolve());p=self.path(root);p.write_text('{');start=time.monotonic()
   with self.assertRaises(json.JSONDecodeError):O.read(p,root,seconds=.1)
   self.assertLess(time.monotonic()-start,.5)
 def test_real_exit_one_not_retried_or_swallowed(self):
  with tempfile.TemporaryDirectory()as root:
   root=str(Path(root).resolve());p=self.path(root);p.write_text(json.dumps(dict(source='OWN_SUBPROCESS_WAIT',native_exit=1,reason=None)))
   fn=R.reuse(R.C.input_failure,dict(Q=Path(root),doc=lambda p:O.read(p,root)))
   with self.assertRaisesRegex(ValueError,'INPUT_NATIVE_FAILED'):fn()
 def test_outside_source_not_read(self):
  with tempfile.TemporaryDirectory()as root,patch.object(Path,'read_text')as read:
   with self.assertRaises(ValueError):O.read(Path(root)/'RELEASE.json',root)
   read.assert_not_called()
 def test_original_code_objects(self):
  for f,o in [(R.main,R.C.main),(R.input_failure,R.C.input_failure),(R.child_snapshot,R.C.child_snapshot),(R.wait_input,R.C.wait_input),(R.run_year,R.C.run_year)]:self.assertIs(f.__code__,o.__code__)
 def test_control_doc_unmodified(self):self.assertIs(R.C.doc,R.main.__globals__['doc'])
if __name__=='__main__':unittest.main()

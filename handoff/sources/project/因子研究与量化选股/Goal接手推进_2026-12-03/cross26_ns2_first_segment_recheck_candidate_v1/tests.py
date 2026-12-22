import unittest,subprocess
from pathlib import Path
import run as R
class Cases(unittest.TestCase):
 def test_two_actual_frontdoors(self):
  for y in ['2024','2025']:
   p=subprocess.run([str(R.G.parents[1]/'.venv-qlib/bin/python'),'-B',str(R.H/'run.py'),'preflight',y],capture_output=True,text=True);self.assertEqual(p.returncode,0,p.stderr)
 def test_original_cli_directory_precondition(self):
  source=(R.G/'cross26_block_continuation_candidate_v6/pair_validation.py').read_text();self.assertIn('target.mkdir(exist_ok=False)',source)
 def test_no_new_producer(self):
  for y in ['2024','2025']:
   import json
   d=json.loads((R.H/y/'VALIDATION_PLAN.json').read_text());old=json.loads(Path(json.loads((R.H/y/'CONFIG.json').read_text())['old_validation_plan']['path']).read_text());self.assertEqual(d['launch'],old['launch']);self.assertEqual(d['exit'],old['exit']);self.assertEqual(d['pairs'],old['pairs']);self.assertEqual(d['segment_execution'],old['segment_execution'])
if __name__=='__main__':unittest.main()

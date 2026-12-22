import pathlib,tempfile,unittest,json
from unittest.mock import patch
import entry as E
import run as R
class FixedYears(unittest.TestCase):
 def test_geometry_is_per_year_not2012constant(self):
  rows=[E.geometry(str(y))for y in range(2013,2024)];self.assertEqual(len(rows),11);self.assertGreater(len({tuple(r['shape'])for r in rows}),1);self.assertEqual(rows[-1]['input_last'],'2024-01-02')
 def test_excluded_years_cannot_dispatch(self):
  for year in ['2012','2024','2025']:
   with self.assertRaisesRegex(ValueError,'ONLY_SUPPORTED'):E.task(year)
 def test_forbidden_factor_oracle_post(self):
  for phase in ['compute','expected','post']:
   with self.assertRaisesRegex(ValueError,'INPUT_ONLY'):E.dispatch('2013',phase,E.task('2013'))
 def test_original_supervisor_one_cap_site_only(self):
  s=R.ORIGINAL.phase_source();self.assertIn('cap=1<<30',s);self.assertIn('>7200',s);self.assertIn("str(HERE/'recover.py')",s)
 def test_interrupted_phase_not_fresh(self):
  with tempfile.TemporaryDirectory()as tmp:
   d=pathlib.Path(tmp);(d/'prepare.log').write_text('ARTIFICIAL');self.assertEqual(R.state(d,'prepare'),'INTERRUPTED_NO_RETRY')
 def test_atomic_receipt_no_overwrite(self):
  with tempfile.TemporaryDirectory()as tmp:
   p=pathlib.Path(tmp)/'receipt.json';E.atomic(p,{'first':1})
   with self.assertRaises(FileExistsError):E.atomic(p,{'second':2})
   self.assertEqual(E.doc(p),{'first':1});self.assertFalse(list(p.parent.glob('*.tmp')))
 def test_passed_own_receipt_reuse_no_phase(self):
  with tempfile.TemporaryDirectory()as tmp:
   root=pathlib.Path(tmp);proof={'status':'ARTIFICIAL_ACCEPTED_METADATA'};(root/'ACCEPTED_INPUT.json').write_text(json.dumps(proof))
   with patch.object(E,'native_root',return_value=root),patch.object(R,'accepted_input',return_value=proof):
    self.assertEqual(R.run_year('2013')['result'],'REUSED_NATIVE_QA_NO_BUFFER_READ')
if __name__=='__main__':unittest.main()

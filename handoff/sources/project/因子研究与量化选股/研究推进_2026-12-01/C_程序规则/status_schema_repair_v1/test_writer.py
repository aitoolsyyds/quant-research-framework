"""Serialization regressions only; no financial calculations or original-output writes."""
from pathlib import Path
import csv,os,tempfile,unittest
import pandas as pd
ROOT=Path(__file__).resolve().parent
BASELINE=os.environ.get('STATUS_WRITER_BASELINE')=='1'
BASE=['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at','permaticker','entry_date','exit_date','entry_price','entry_zero_volume','exit_price','exit_zero_volume','cash_per_normalized_share','unknown_economic_event','rights_exception','dividend_value_invalid','valuation_status','missing_reason','entry_at','exit_at','entry_wealth','exit_wealth','currency','valuation_policy_id','source_evidence_ref','normalized_shares','split_quantity_multiplier','buyer_relationship_metadata_rows','unit_error']
ROUTE='verified_cash_right_held_to_fixed_horizon'
if not BASELINE:from fixed_status_writer import FixedStatusWriter,STATUS_COLUMNS,typed_frame

def record(sid=1):
 return dict(period_id='202203',security_id=f'SHARADAR:{sid}',horizon_id='1m',signal_available_at='2022-03-31T20:00:01+00:00',expected_entry_at='2022-04-01T13:30:00+00:00',expected_exit_at='2022-05-02T13:30:00+00:00',permaticker=sid,entry_date='2022-04-01',exit_date='2022-05-02',entry_price=10.125,entry_zero_volume=False,exit_price=11.25,exit_zero_volume=pd.NA,cash_per_normalized_share=0.205,unknown_economic_event=False,rights_exception=True,dividend_value_invalid=False,valuation_status='action_unresolved',missing_reason='known_unresolved_right_inclusive_window',entry_at='2022-04-01T13:30:00+00:00',exit_at='2022-05-02T13:30:00+00:00',entry_wealth=float('nan'),exit_wealth=float('nan'),currency='USD',valuation_policy_id='test-only',source_evidence_ref='PROGRAM_SCHEMA_FIXTURE_NOT_MARKET_DATA',normalized_shares=1,split_quantity_multiplier=1,buyer_relationship_metadata_rows=0,unit_error=True)

def write(path,frames):
 if BASELINE:
  for i,f in enumerate(frames):f.to_csv(path,mode='a',index=False,header=i==0)
 else:
  with FixedStatusWriter(path,allowed_root=ROOT) as writer:
   for f in frames:writer.append(f)

class FixedSchemaTests(unittest.TestCase):
 def roundtrip(self,frames):
  with tempfile.TemporaryDirectory(dir=ROOT) as folder:
   path=Path(folder)/'status.csv';write(path,frames)
   with path.open(newline='') as stream:rows=list(csv.reader(stream))
   self.assertEqual(rows[0],BASE+['route']);self.assertTrue(all(len(r)==31 for r in rows))
   with path.open(newline='') as stream:return list(csv.DictReader(stream))
 def test_first_without_then_with_route(self):
  data=self.roundtrip([pd.DataFrame([record(1)])[BASE],pd.DataFrame([dict(record(2),route=ROUTE)])[BASE+['route']]])
  self.assertEqual([r['route'] for r in data],['',ROUTE])
 def test_first_with_then_without_route(self):
  data=self.roundtrip([pd.DataFrame([dict(record(1),route=ROUTE)])[BASE+['route']],pd.DataFrame([record(2)])[BASE]])
  self.assertEqual([r['route'] for r in data],[ROUTE,''])
 def test_same_width_column_reordering(self):
  frame=pd.DataFrame([dict(record(1),route=ROUTE)])[BASE+['route']]
  data=self.roundtrip([frame,frame.iloc[:,::-1]])
  self.assertEqual(data[0],data[1])
 def test_actual_rows_route_appears_then_disappears(self):
  data=self.actual_frames()
  rows=self.roundtrip(data)
  self.assertEqual(rows[0]['route'],'');self.assertEqual(rows[1]['route'],ROUTE);self.assertEqual(rows[2]['route'],'')
 def test_actual_rows_first_chunk_has_route_then_absent(self):
  data=self.actual_frames();rows=self.roundtrip([data[1],data[0]])
  self.assertEqual(rows[0]['route'],ROUTE);self.assertEqual(rows[1]['route'],'')
 def actual_frames(self):
  source=ROOT.parent/'implementation_v2/runs/first_pair_native_2010_2025_v1/202203/wealth_status.csv'
  with source.open(newline='') as stream:
   reader=csv.reader(stream);next(reader);plain=None;route=None
   for row in reader:
    if len(row)==30 and plain is None:plain=dict(zip(BASE,row))
    if len(row)==31 and row[-1]==ROUTE:route=dict(zip(BASE+['route'],row));break
  self.assertIsNotNone(plain);self.assertIsNotNone(route)
  return [pd.DataFrame([plain])[BASE],pd.DataFrame([route])[BASE+['route']],pd.DataFrame([plain])[BASE]]
 @unittest.skipIf(BASELINE,'new writer only')
 def test_booleans_numbers_and_unknown_not_drift(self):
  a=record(1);b=record(2);b.update(entry_zero_volume=0.0,exit_zero_volume=1.0,entry_price=1e-12,exit_price=123456.123456789)
  data=self.roundtrip([pd.DataFrame([a]),pd.DataFrame([dict(b,route=ROUTE)])])
  out=typed_frame(data)
  self.assertEqual(str(out.entry_zero_volume.dtype),'boolean');self.assertFalse(out.entry_zero_volume.iloc[1]);self.assertTrue(out.exit_zero_volume.iloc[1]);self.assertTrue(pd.isna(out.exit_zero_volume.iloc[0]))
  self.assertEqual(out.entry_price.iloc[1],1e-12);self.assertEqual(out.exit_price.iloc[1],123456.123456789)
  self.assertTrue(out.valuation_status.eq('action_unresolved').all());self.assertTrue(out.entry_wealth.isna().all() and out.exit_wealth.isna().all());self.assertTrue(pd.isna(out.route.iloc[0]))
 @unittest.skipIf(BASELINE,'new writer only')
 def test_missing_core_unknown_extra_rejected(self):
  for frame in [pd.DataFrame([record()]).drop(columns='exit_wealth'),pd.DataFrame([dict(record(),surprise='x')])]:
   with tempfile.TemporaryDirectory(dir=ROOT) as folder:
    with FixedStatusWriter(Path(folder)/'bad.csv',allowed_root=ROOT) as writer:
     with self.assertRaises(ValueError):writer.append(frame)
 @unittest.skipIf(BASELINE,'new writer only')
 def test_chunk_size_changes_do_not_change_csv(self):
  frame=pd.DataFrame([dict(record(i),route=ROUTE if i%3==0 else None) for i in range(1,11)])
  with tempfile.TemporaryDirectory(dir=ROOT) as folder:
   a=Path(folder)/'a.csv';b=Path(folder)/'b.csv';write(a,[frame]);write(b,[frame.iloc[:3],frame.iloc[3:8],frame.iloc[8:]])
   self.assertEqual(a.read_bytes(),b.read_bytes())
if __name__=='__main__':unittest.main(verbosity=2)

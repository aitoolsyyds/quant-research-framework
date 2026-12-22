"""Artificial fixtures only; no paid rows, actual identifiers or real cases."""
import unittest
from decimal import Decimal
from action_adapter import *

D = {
 'mergerfrom':dict(source_unit_mode='MARKETCAP',allowed_route='METADATA',official_unittype='USD millions'),
 'spinoff':dict(source_unit_mode='RATIO',allowed_route='REVIEW',official_unittype='ratio'),
 'spacunitseparation':dict(source_unit_mode='TERMS',allowed_route='REVIEW',official_unittype='N/A'),
 'dividend':dict(source_unit_mode='SNAPSHOT_CASH',allowed_route='DIVIDEND',official_unittype='USD/share')}
SID='SHARADAR:999999999'
def row(a,value=None):
 return dict(security_id=SID,date='2020-02-03',action=a,value=value,**D[a])
def assess(rows,**kw):
 return assess_window(SID,'2020-01-02','2020-04-01',rows,D,**kw)
class Tests(unittest.TestCase):
 def test_ascii_id_and_numeric_parser(self):
  for v in ('SHARADAR:1٢','SHARADAR:01','SHARADAR:0'):
   with self.assertRaises(ValueError):native_id(v)
  for v in ('1_0',' 5 ','１２'):
   with self.assertRaises(ValueError):amount(v)
  self.assertEqual(amount('1E+2'),Decimal(100))
 def test_fixed_boundaries(self):
  with self.assertRaises(ValueError):fixed_cash_wealth(80,'2020-01-02','2020-02-01','2020-02-03',100,complete_cash_only=True,unresolved_right=False)
  with self.assertRaises(ValueError):fixed_cash_wealth(80,'2020-01-02','2020-07-01','2020-02-03',100,[('2020-02-03',1)],complete_cash_only=True,unresolved_right=False)
 def test_reversed_action_order(self):
  self.assertEqual(assess([row('spinoff',.5),row('mergerfrom',9999)])['status'],'WAIT_SCOPE')
 def test_metadata_not_payout(self):
  a=assess([row('mergerfrom',9999)])
  self.assertEqual(a['status'],'PASS_TYPED_ACTION_DATA_ONLY');self.assertFalse(a['holding_window_cleared'])
 def test_adjacent_spinoff_survives(self):
  a=assess([row('mergerfrom',9999),row('spinoff',.5)])
  self.assertEqual(a['status'],'WAIT_SCOPE');self.assertIn('RIGHTS_OR_CONTINUITY_REQUIRED:spinoff',a['blocking_reasons'])
 def test_blank_separation_is_not_nothing(self):
  self.assertEqual(assess([row('spacunitseparation')])['status'],'WAIT_SCOPE')
 def test_signature_mismatch(self):
  r=row('mergerfrom',9999);r['source_unit_mode']='CASH'
  self.assertEqual(assess([r])['status'],'WAIT_SCOPE')
 def test_invalid_dividend_sticky(self):
  for v in (None,-1,'NaN','Infinity',True):
   self.assertIn('INVALID_DIVIDEND',assess([row('mergerfrom'),row('dividend',v)])['blocking_reasons'])
 def test_units(self):
  self.assertEqual(cash_to_snapshot(100,2),Decimal(50))
  self.assertEqual(stock_to_snapshot(.5,2,4),Decimal(1))
  for f in (0,-1,'NaN',True):
   with self.assertRaises(ValueError):cash_to_snapshot(100,f)
  with self.assertRaises(ValueError):cash_to_snapshot(100,1,'CAD')
 def test_complete_cash_retains_horizon(self):
  a=fixed_cash_wealth(80,'2020-01-02','2020-07-01','2020-02-03',100,[('2020-01-15',2)],complete_cash_only=True,unresolved_right=False)
  self.assertEqual(a['wealth'],'102');self.assertEqual(a['exit_date'],'2020-07-01');self.assertEqual(Decimal(a['return']),Decimal('.275'))
 def test_unknown_right_not_zero(self):
  with self.assertRaises(ValueError):fixed_cash_wealth(80,'2020-01-02','2020-07-01','2020-02-03',100,complete_cash_only=True,unresolved_right=True)
 def test_event_entry_excluded_from_cash(self):
  with self.assertRaises(ValueError):fixed_cash_wealth(80,'2020-02-03','2020-07-01','2020-02-03',100,complete_cash_only=True,unresolved_right=False)
 def test_exception_inclusive_and_dates_strict(self):
  ex={'security_id':SID,'event_date':'2020-01-02'}
  self.assertEqual(assess([],exceptions=[ex])['status'],'WAIT_SCOPE')
  ex['event_date']='20200102'
  with self.assertRaises(ValueError):assess([],exceptions=[ex])
 def test_wrong_class_does_not_join(self):
  r=row('spinoff');r['security_id']='SHARADAR:999999998'
  self.assertEqual(assess([r])['status'],'PASS_TYPED_ACTION_DATA_ONLY')
 def test_entry_dividend_ambiguous(self):
  r=row('dividend',1);r['date']='2020-01-02'
  self.assertEqual(assess([r])['status'],'WAIT_SCOPE')
if __name__=='__main__':unittest.main(verbosity=2)

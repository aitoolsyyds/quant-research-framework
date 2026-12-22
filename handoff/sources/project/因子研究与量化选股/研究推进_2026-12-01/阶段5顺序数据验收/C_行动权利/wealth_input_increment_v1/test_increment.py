"""Artificial data-only invariance and ambiguity fixtures."""
import unittest,tempfile
from pathlib import Path
from unittest.mock import patch
from decimal import Decimal
import pandas as pd
from unit_precision import UnitResolver,quote_interval


def resolver(events,quotes,category='Domestic Common Stock'):
    action=pd.DataFrame([dict(permaticker=1,date=day,action=a,value=v) for day,a,v in events],columns=['permaticker','date','action','value'])
    boundary=pd.DataFrame([dict(permaticker=1,date=day,close=c,closeunadj=r) for day,c,r in quotes],columns=['permaticker','date','close','closeunadj'])
    meta=pd.DataFrame([dict(table='stocks',permaticker='1',category=category,currency='USD')])
    temp=tempfile.TemporaryDirectory();store=Path(temp.name)
    pd.DataFrame([dict(source_max_date='2026-11-27')]).to_csv(store/'security_index.csv',index=False)
    obj=UnitResolver(action,boundary,meta,store,'synthetic');obj.exact=lambda pid,day:None
    obj._temp=temp
    return obj

class Tests(unittest.TestCase):
 def test_noninteger_reported_ratio_not_integer_round(self):
  r=resolver([('2025-01-01','split','0.736817')],[('2020-01-02',100,73.682)])
  x=r.resolve(1,'2020-01-03');self.assertAlmostEqual(x['factor'],.736817);self.assertIn('SUPPORTED',x['status'])
 def test_after_price_snapshot_action_not_double_adjusted(self):
  r=resolver([('2026-11-30','split','0.028571429')],[('2024-01-02',100,100)])
  self.assertEqual(r.resolve(1,'2024-01-05')['factor'],1)
 def test_future_ratio_only_with_intervening_split(self):
  r=resolver([('2020-02-03','split','2')],[('2020-03-02',10,10)])
  x=r.resolve(1,'2020-01-02');self.assertTrue(x['unit_basis_after_event']);self.assertEqual(x['factor'],2)
  # Same original exit price30; nominal0.5 shares*raw60 == normalized1share*30.
  self.assertEqual(.5*x['factor']*30,.5*60)
  r2=resolver([('2020-02-03','split','2')],[('2020-03-02',170,170)])
  self.assertEqual(r2.resolve(1,'2020-01-02')['factor'],x['factor'])
 def test_future_unit_transition_unknown_rejected(self):
  r=resolver([('2020-02-03','spacunitseparation','1')],[('2020-03-02',10,10)])
  self.assertEqual(r.resolve(1,'2020-01-02')['status'],'WAIT_POST_EVENT_UNIT_CHAIN_OR_CURRENCY')
 def test_adr_interval_not_automatically_double_counted(self):
  r=resolver([('2020-02-03','split','2'),('2020-02-03','adrratiosplit','2')],[('2020-03-02',10,10)])
  self.assertEqual(r.resolve(1,'2020-01-02')['factor'],2)
  r=resolver([('2020-02-03','adrratiosplit','2')],[('2020-03-02',10,10)])
  self.assertEqual(r.resolve(1,'2020-01-02')['status'],'WAIT_POST_ANCHOR_ADR_UNIT_MAPPING')
 def test_source_conflict_stays_unknown(self):
  r=resolver([('2025-01-01','split','2')],[('2020-01-02',100,100)])
  self.assertEqual(r.resolve(1,'2020-01-03')['status'],'WAIT_ACTION_PRODUCT_QUOTE_CONFLICT')
 def test_visible_digits_are_range_not_exact(self):
  low,high=quote_interval(.267,2.666)
  self.assertLess(low,Decimal('.1'));self.assertGreater(high,Decimal('.1'))
if __name__=='__main__':unittest.main(verbosity=2)

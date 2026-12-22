"""Explicit artificial classification fixtures plus real clock-interface checks; no factors/labels."""
from types import SimpleNamespace
import unittest
from legacy_v2_rule import classify_v2,state
from universe import HistoricalUniverse

class FixtureBoundaries(unittest.TestCase):
 def context(self,*,start='2010-01-01',end='',category='Domestic Common Stock',sep='',unit=False,venue=None,sic=None):
  r={'ticker':'FIXTURE','permaticker':'999999999','category':category,'isdelisted':'Y' if end else 'N','lastpricedate':end or '2026-12-31'}
  life={'listed_dates':start,'initiated_dates':'','last_trade_exit_dates':end,'common_unit_separation_dates':sep,'start_evidence':'FIXTURE_NOT_REAL_MARKET_DATA'}
  ctx=SimpleNamespace(life={'FIXTURE':life},exchanges={'FIXTURE':venue or [{'start_date':start,'end_date_inclusive':'','exchange':'NASDAQ'}]},sics={'FIXTURE':sic or [{'start_date':'1900-01-01','end_date_exclusive':'','sic_code':'3571'}]},venue_bad=set(),sic_bad=set(),unit_perms={999999999} if unit else set())
  return r,ctx
 def test_last_trade_day_inclusive(self):
  r,c=self.context(end='2020-01-31');self.assertTrue(classify_v2(r,c,'2020-01-31')['eligible']);self.assertEqual(classify_v2(r,c,'2020-02-03')['reason'],'AFTER_SOURCE_LAST_TRADE_EXIT')
 def test_listing_on_delayed_decision_day(self):
  r,c=self.context(start='2020-02-03');self.assertFalse(classify_v2(r,c,'2020-01-31')['eligible']);self.assertTrue(classify_v2(r,c,'2020-02-03')['eligible'])
 def test_one_day_security_never_at_month_end_is_not_pretrimmed(self):
  r,c=self.context(start='2020-02-03',end='2020-02-03');self.assertFalse(classify_v2(r,c,'2020-01-31')['eligible']);self.assertTrue(classify_v2(r,c,'2020-02-03')['eligible']);self.assertFalse(classify_v2(r,c,'2020-02-28')['eligible'])
 def test_venue_change_and_SIC_exclusive_boundary(self):
  venue=[{'start_date':'2010-01-01','end_date_inclusive':'2020-02-02','exchange':'NYSE'},{'start_date':'2020-02-03','end_date_inclusive':'','exchange':'NASDAQ'}]
  r,c=self.context(venue=venue);self.assertFalse(classify_v2(r,c,'2020-01-31')['eligible']);self.assertTrue(classify_v2(r,c,'2020-02-03')['eligible'])
  sic=[{'start_date':'1900-01-01','end_date_exclusive':'2020-02-03','sic_code':'6798'},{'start_date':'2020-02-03','end_date_exclusive':'','sic_code':'3571'}]
  r,c=self.context(sic=sic);self.assertEqual(classify_v2(r,c,'2020-01-31')['reason'],'EXCLUDED_HISTORICAL_SIC6798_REIT_PROXY');self.assertTrue(classify_v2(r,c,'2020-02-03')['eligible'])
 def test_unit_separation_and_ADR_unknown_not_silently_common(self):
  r,c=self.context(sep='2020-02-03');self.assertEqual(classify_v2(r,c,'2020-01-31')['reason'],'UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION');self.assertTrue(classify_v2(r,c,'2020-02-03')['eligible'])
  r,c=self.context(unit=True);self.assertEqual(classify_v2(r,c,'2020-02-03')['reason'],'EXCLUDED_EXPLICIT_UNIT_SECURITY')
  r,c=self.context(category='ADR Common Stock');v=classify_v2(r,c,'2020-02-03');self.assertFalse(v['eligible']);self.assertTrue(v['uncertain'])
 def test_chain_conflict_remains_local_unknown(self):
  r,c=self.context();c.venue_bad.add('FIXTURE');v=classify_v2(r,c,'2020-02-03');self.assertTrue(v['uncertain']);self.assertEqual(v['reason'],'UNKNOWN_EXCHANGE_CHAIN_CONFLICT')

class ClockInterface(unittest.TestCase):
 @classmethod
 def setUpClass(cls):cls.u=HistoricalUniverse()
 def test_full_master_default_and_explicit_subset(self):
  f=self.u.query_at('2020-02-03T21:00:01Z',period_id='202001');self.assertEqual(len(f),21052)
  one=self.u.query_at('2020-02-03T21:00:01Z',period_id='202001',security_ids=['SHARADAR:199059']);self.assertEqual(len(one),1);self.assertFalse(one.strict_known_at_proven.iloc[0])
 def test_ny_date_and_naive_clock(self):
  day,*_=self.u.resolve_clock('2020-02-04T00:30:00Z');self.assertEqual(day,'2020-02-03')
  with self.assertRaises(ValueError):self.u.query_at('2020-02-03T21:00:01',security_ids=[])
 def test_date_only_is_explicit_conditional_state(self):
  row=self.u.query_at('2020-02-03',security_ids=['SHARADAR:199059']).iloc[0];self.assertEqual(row.decision_at,'');self.assertEqual(row.clock_precision,'DATE_ONLY_EXPLICIT_NO_INSTANT_CLAIM');self.assertFalse(row.strict_known_at_proven)
if __name__=='__main__':unittest.main(verbosity=2)

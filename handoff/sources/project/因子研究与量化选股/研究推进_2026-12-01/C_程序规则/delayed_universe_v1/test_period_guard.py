"""Narrow metadata guard regression; real source lookup, no universe rebuild."""
import unittest
from universe import HistoricalUniverse

class PeriodGuard(unittest.TestCase):
 @classmethod
 def setUpClass(cls):cls.u=HistoricalUniverse()
 def test_invalid_calendar_months_rejected(self):
  for period in ['202000','202013']:
   with self.subTest(period=period):
    with self.assertRaises(ValueError):self.u.query_at('2020-02-03T21:00:01Z',period_id=period,security_ids=['SHARADAR:199995'])
 def test_noncanonical_shapes_rejected(self):
  for period in ['2020-01','202001.0',202001]:
   with self.subTest(period=period):
    with self.assertRaises(ValueError):self.u.query_at('2020-02-03T21:00:01Z',period_id=period,security_ids=['SHARADAR:199995'])
 def test_valid_observation_month_differs_from_decision_month(self):
  row=self.u.query_at('2010-02-01T21:00:01Z',period_id='201001',security_ids=['SHARADAR:199995']).iloc[0]
  self.assertEqual(row.period_id,'201001');self.assertEqual(row.decision_date,'2010-02-01')
if __name__=='__main__':unittest.main(verbosity=2)

"""Artificial unit fixtures,not assertions of errors in source market records."""
import argparse,importlib.util,sys,unittest
from decimal import Decimal
from pathlib import Path
import numpy as np,pandas as pd
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
parser=argparse.ArgumentParser();parser.add_argument('--target',choices=['old','new'],default='new');args,rest=parser.parse_known_args()
path=HERE.parent/'size_adapter_v1/adapter.py' if args.target=='old' else HERE/'adapter.py'
spec=importlib.util.spec_from_file_location('boundary_target_'+args.target,path);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)

class BoundaryTests(unittest.TestCase):
 def fixture(self):
  cal=pd.DataFrame({'session_date':pd.to_datetime(['2020-01-02','2020-01-03','2020-01-06','2020-01-07']),
       'close_at':pd.to_datetime(['2020-01-02T21:00:00Z','2020-01-03T21:00:00Z','2020-01-06T21:00:00Z','2020-01-07T21:00:00Z'])})
  vendor=pd.DataFrame({'permaticker':[196290],'ticker':['A'],'date':['2020-01-02'],'lastupdated':['2020-01-02'],'marketcap':['1.0']})
  shares=pd.DataFrame(columns=['permaticker','date','lastupdated','dimension','reportperiod','sharesbas','sharefactor','currency_metadata_at_snapshot'])
  prices=pd.DataFrame(columns=['permaticker','date','lastupdated','close'])
  v,s,p=module.prepare_sources(vendor,shares,prices,cal)
  policy={'vendor_max_age_sessions':10,'price_max_age_sessions':1,'share_max_age_calendar_days':180,'report_max_age_calendar_days':240,'allowed_sharefactor_values':[1.0],'proxy_currency':'USD'}
  return v,s,p,cal,policy
 def calculate(self,ids,clocks=None,source_change=None,cohort_extra=None):
  v,s,p,cal,policy=self.fixture()
  if source_change is not None:v=source_change(v)
  cohort=pd.DataFrame({'permaticker':ids,'ticker':['A']*len(ids)})
  if cohort_extra is not None:cohort=cohort_extra(cohort)
  return module.calculate_size_diagnostics(v,s,p,cal,cohort,clocks or [pd.Timestamp('2020-01-06T21:00:00Z')],policy)
 def test_fractional_native_id_rejected(self):
  with self.assertRaises(ValueError):self.calculate([196290.5])
 def test_duplicate_cohort_rejected(self):
  with self.assertRaises(ValueError):self.calculate([196290,196290])
 def test_valid_exact_integer_inputs(self):
  for key in [196290,np.int64(196290),196290.0,Decimal('196290.0'),'196290']:
   with self.subTest(key=repr(key)):
    result=self.calculate([key]);self.assertEqual(result.security_id.iloc[0],'SHARADAR:196290');self.assertEqual(result.vendor_reported_marketcap_snapshot_USD.iloc[0],1_000_000.)
 def test_bad_cohort_types_rejected(self):
  for key in [True,np.bool_(True),False,0,-1,float('nan'),float('inf'),Decimal('NaN'),Decimal('196290.5'),None,'196290.0',' 196290','+196290','0196290','1.96290e5',float(2**53),[196290]]:
   with self.subTest(key=repr(key)):
    with self.assertRaises(ValueError):self.calculate([key])
 def test_mixed_duplicate_rejected_after_normalization(self):
  with self.assertRaises(ValueError):self.calculate([196290,'196290'])
 def test_score_duplicate_rejected(self):
  with self.assertRaises(ValueError):self.calculate([196290],[pd.Timestamp('2020-01-06T21:00:00Z')]*2)
 def test_same_instant_different_zone_rejected(self):
  with self.assertRaises(ValueError):self.calculate([196290],[pd.Timestamp('2020-01-06T21:00:00Z'),pd.Timestamp('2020-01-06T16:00:00-05:00')])
 def test_naive_and_missing_clock_rejected(self):
  for clock in [pd.Timestamp('2020-01-06'),pd.NaT,None]:
   with self.subTest(clock=repr(clock)):
    with self.assertRaises(ValueError):self.calculate([196290],[clock])
 def test_source_fraction_rejected(self):
  with self.assertRaises(ValueError):self.calculate([196290],source_change=lambda v:v.assign(permaticker=196290.5))
 def test_source_security_id_mismatch_rejected(self):
  for sid in ['SHARADAR:196291',None,' SHARADAR:196290']:
   with self.subTest(sid=sid):
    with self.assertRaises(ValueError):self.calculate([196290],source_change=lambda v:v.assign(security_id=sid))
 def test_cohort_security_id_mismatch_rejected(self):
  with self.assertRaises(ValueError):self.calculate([196290],cohort_extra=lambda v:v.assign(security_id='SHARADAR:196291'))
 def test_source_integer_string_normalized(self):
  result=self.calculate(['196290'],source_change=lambda v:v.assign(permaticker='196290',security_id='SHARADAR:196290'))
  self.assertEqual(result.vendor_reported_marketcap_snapshot_USD.iloc[0],1_000_000.)
 def test_source_bool_rejected_in_preparation(self):
  cal=self.fixture()[3];vendor=pd.DataFrame({'permaticker':[True],'date':['2020-01-02'],'lastupdated':['2020-01-02']});empty=pd.DataFrame(columns=['permaticker','date','lastupdated','dimension'])
  with self.assertRaises(ValueError):module.prepare_sources(vendor,empty,empty,cal)

if __name__=='__main__':unittest.main(argv=[sys.argv[0],*rest],verbosity=2)

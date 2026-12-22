import json, math, os, tempfile, unittest, hashlib, subprocess, sys
from pathlib import Path
import pandas as pd
import legacy_kernels as old

HERE=Path(__file__).resolve().parent
BASELINE=os.environ.get('PATCH_BASELINE')=='1'
if not BASELINE:
 import patch


def fixture(value=0.2):
 plans=pd.DataFrame([dict(period_id='202310',security_id='SHARADAR:198850',horizon_id='1m',signal_available_at='2023-09-29T20:00:01Z',expected_entry_at='2023-10-02T13:30:00Z',expected_exit_at='2023-11-01T13:30:00Z')])
 quotes=pd.DataFrame([dict(permaticker=198850,date='2023-10-02',open=94.,zero_volume=False),dict(permaticker=198850,date='2023-11-01',open=float('nan'),zero_volume=False)])
 actions=pd.DataFrame([dict(permaticker=198850,date='2023-10-05',action='dividend',value_numeric=value),dict(permaticker=198850,date='2023-10-13',action='acquisitioncash',value_numeric=95.)])
 rights=[dict(security_id='SHARADAR:198850',economic_event_date='2023-10-13',right_components={'type':'cash_right'},cash_USD_per_snapshot_target_unit='95')]
 return plans,quotes,actions,rights


def calculate(value,unit_ok=True):
 plans,quotes,actions,rights=fixture(value)
 values,status=old.wealth_candidates(plans,quotes,actions,[],'program-check-only')
 if BASELINE:
  status['unit_error']=not unit_ok
  return old.apply_verified_cash_rights(values,status,actions,rights)[1]
 units=patch.unit_contract('program-check-only')
 if not unit_ok: units['actions_unit_mode']='nominal_event_share'
 return patch.safe_wealth(plans,quotes,actions,rights,[],units)[1]


class CashIsolation(unittest.TestCase):
 def test_invalid_dividend_cannot_be_restored_by_cash_right(self):
  for value in [None,-0.2,float('nan'),float('inf'),-float('inf')]:
   with self.subTest(value=value):
    status=calculate(value)
    self.assertNotEqual(status.iloc[0].valuation_status,'accepted_economic_wealth')
    self.assertTrue(pd.isna(status.iloc[0].exit_wealth))
 def test_unit_error_cannot_be_restored_by_cash_right(self):
  status=calculate(0.2,unit_ok=False)
  self.assertNotEqual(status.iloc[0].valuation_status,'accepted_economic_wealth')
  self.assertTrue(pd.isna(status.iloc[0].exit_wealth))


@unittest.skipIf(BASELINE,'new facade only')
class FacadeBehavior(unittest.TestCase):
 def test_valid_cash_and_dividend(self):
  row=calculate(0.2).iloc[0]
  self.assertEqual(row.valuation_status,'accepted_economic_wealth')
  self.assertAlmostEqual(row.exit_wealth,95.2)
  self.assertEqual(row.exit_at,pd.Timestamp('2023-11-01T13:30:00Z'))
 def test_unknown_cvr_and_exception_stay_isolated(self):
  for kind in ['cvr','exception','unit_column','rights_unit','role']:
   plans,q,a,r=fixture();exceptions=[]
   if kind=='cvr':a.loc[len(a)]=[198850,'2023-10-13','acquisitioncvr',0.]
   if kind=='exception':exceptions=[{'security_id':'SHARADAR:198850','event_date':'2023-10-13'}]
   if kind=='unit_column':a['source_unit_mode']='nominal_event_share'
   if kind=='rights_unit':r[0]['source_unit_mode']='nominal_event_share'
   if kind=='role':a.loc[len(a)]=[198850,'2023-10-13','acquisitionof',0.]
   _,s=patch.safe_wealth(plans,q,a,r,exceptions,patch.unit_contract('fixture'))
   self.assertNotEqual(s.iloc[0].valuation_status,'accepted_economic_wealth',kind)
 def test_same_event_day_entry_not_cash_holder(self):
  p,q,a,r=fixture();p['expected_entry_at']='2023-10-13T13:30:00Z'
  q.loc[0,'date']='2023-10-13'
  _,s=patch.safe_wealth(p,q,a,r,[],patch.unit_contract('fixture'))
  self.assertNotEqual(s.iloc[0].valuation_status,'accepted_economic_wealth')
 def test_future_fields_and_causal_clock_rejected(self):
  frame=pd.DataFrame([dict(period_id='202310',security_id='SHARADAR:198850',factor_id='Mom12m',raw_value=1.,direction=1,source_representation='raw',latest_input_available_at='2023-09-28T20:00:00Z',signal_available_at='2023-09-29T20:00:01Z')])
  for extra in ['forward_return','label_status','future_open']:
   with self.assertRaises(ValueError):patch.score_features(frame.assign(**{extra:1}))
  with self.assertRaises(ValueError):patch.score_features(frame.assign(latest_input_available_at='2023-10-01T00:00:00Z'))
  with self.assertRaises(ValueError):patch.score_features(frame.assign(signal_available_at='2023-09-29'))
  scores=patch.score_features(frame)
  self.assertEqual(scores.score.iloc[0],1.)
  self.assertEqual(scores.security_id.iloc[0],'SHARADAR:198850')
 def test_signed_direction_not_applied_twice(self):
  rows=[]
  for sid,value in [(1,-0.1),(2,-0.3)]:
   rows.append(dict(period_id='202310',security_id=f'SHARADAR:{sid}',factor_id='AssetGrowth',raw_value=value,direction=-1,source_representation='signed',latest_input_available_at='2023-09-01T20:00:00Z',signal_available_at='2023-09-29T20:00:01Z'))
  out=patch.score_features(pd.DataFrame(rows)).set_index('security_id')
  self.assertEqual(out.loc['SHARADAR:1','score'],1.)
 def test_output_roots_and_symlinks_rejected(self):
  with tempfile.TemporaryDirectory(dir=HERE) as td:
   root=Path(td);(root/'allowed').mkdir();(root/'outside').mkdir()
   with self.assertRaises(ValueError):patch.output_directory(root/'allowed',root/'outside'/'run')
   (root/'allowed'/'escape').symlink_to(root/'outside',target_is_directory=True)
   with self.assertRaises(ValueError):patch.output_directory(root/'allowed',root/'allowed'/'escape'/'run')
   with self.assertRaises(ValueError):patch.output_directory(patch.OLD,patch.OLD/'must-not-exist')
   out=patch.output_directory(root/'allowed',root/'allowed'/'run')
   self.assertTrue(out.is_dir())
   with self.assertRaises(FileExistsError):patch.output_directory(root/'allowed',out)
 def test_large_input_is_not_read_or_hashed(self):
  with tempfile.TemporaryDirectory(dir=HERE) as td:
   p=Path(td)/'large.json';p.write_text('[]');p.open('ab').truncate(patch.MAX_BYTES+1)
   with self.assertRaises(ValueError):patch.read_reference({'path':str(p),'sha256':'0'*64,'bytes':patch.MAX_BYTES+1})
 def test_tampered_reference_rejected(self):
  with tempfile.TemporaryDirectory(dir=HERE) as td:
   p=Path(td)/'x.json';p.write_text('[]')
   with self.assertRaises(ValueError):patch.read_reference({'path':str(p),'sha256':'0'*64,'bytes':2})
 def test_cli_score_and_future_label_rejection(self):
  with tempfile.TemporaryDirectory(dir=HERE) as td:
   root=Path(td);features=root/'features.csv'
   frame=pd.DataFrame([dict(period_id='202310',security_id='SHARADAR:198850',factor_id='Mom12m',raw_value=1.,direction=1,source_representation='raw',latest_input_available_at='2023-09-28T20:00:00Z',signal_available_at='2023-09-29T20:00:01Z')])
   for bad in [False,True]:
    payload=frame.assign(forward_return=100.) if bad else frame
    payload.to_csv(features,index=False)
    ref={'path':str(features),'sha256':hashlib.sha256(features.read_bytes()).hexdigest(),'bytes':features.stat().st_size}
    contract=root/'contract.json';contract.write_text(json.dumps({'mode':'score','inputs':{'features':ref}}))
    target=root/'output'/('bad' if bad else 'good')
    proc=subprocess.run([sys.executable,str(HERE/'patch.py'),'--contract',str(contract),'--output-root',str(root/'output'),'--output',str(target)],capture_output=True,text=True)
    if bad:
     self.assertNotEqual(proc.returncode,0)
     self.assertFalse(target.exists())
    else:
     self.assertEqual(proc.returncode,0,proc.stderr)
     self.assertFalse(json.loads((target/'run_receipt.json').read_text())['labels_generated'])
     self.assertEqual(pd.read_csv(target/'scores.csv').security_id.iloc[0],'SHARADAR:198850')
 def test_wealth_cli_bound_inputs_and_no_labels(self):
  with tempfile.TemporaryDirectory(dir=HERE) as td:
   root=Path(td);p,q,a,r=fixture();inputs={}
   for name,obj in dict(plans=p,quotes=q,actions=a,rights=r,exceptions=[],units=patch.unit_contract('program-check-only')).items():
    file=root/(name+('.csv' if isinstance(obj,pd.DataFrame) else '.json'))
    if isinstance(obj,pd.DataFrame):obj.to_csv(file,index=False)
    else:file.write_text(json.dumps(obj))
    inputs[name]={'path':str(file),'sha256':hashlib.sha256(file.read_bytes()).hexdigest(),'bytes':file.stat().st_size}
   contract=root/'contract.json';contract.write_text(json.dumps({'mode':'wealth','inputs':inputs}))
   out=root/'output'/'valid'
   receipt=patch.run(contract,root/'output',out)
   self.assertFalse(receipt['labels_generated'])
   self.assertFalse((out/'candidate_labels.csv').exists())
   self.assertAlmostEqual(pd.read_csv(out/'candidate_wealth.csv').exit_wealth.iloc[0],95.2)
 def test_exact_buyer_role_only_and_same_day_actions_retained(self):
  evidence=HERE.parent.parent/'B_数据适配/acquisitionof_role_evidence.json'
  acceptance=HERE.parents[2]/'中控/新中控接手_2026-12-01/B_数据适配中控验收.json'
  policy={name:{'path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'bytes':path.stat().st_size} for name,path in [('evidence',evidence),('acceptance',acceptance)]}
  pair=pd.DataFrame(json.loads(evidence.read_text())['pair'])
  typed_columns=['permaticker','date','action','value_numeric','economic_role','source_unit_mode','allowed_route','official_unittype']
  for variant in ['buyer','target','wrong_units','wrong_role','wrong_action','same_day_cvr','same_day_dividend']:
   row=pair.iloc[[1 if variant=='target' else 0]][typed_columns].copy();sid=int(row.permaticker.iloc[0])
   if variant=='wrong_units':row['source_unit_mode']='per_share_cash'
   if variant=='wrong_role':row['economic_role']='unknown'
   if variant=='wrong_action':row['action']='acquisitionstock'
   if variant in ['same_day_cvr','same_day_dividend']:
    extra=row.copy();extra['action']='acquisitioncvr' if variant=='same_day_cvr' else 'dividend';extra['value_numeric']=0.2;extra['source_unit_mode']=patch.UNIT
    row=pd.concat([row,extra],ignore_index=True)
   p=pd.DataFrame([dict(period_id='202611',security_id=f'SHARADAR:{sid}',horizon_id='1m',signal_available_at='2026-10-30T20:00:01Z',expected_entry_at='2026-11-02T14:30:00Z',expected_exit_at='2026-12-01T14:30:00Z')])
   q=pd.DataFrame([dict(permaticker=sid,date='2026-11-02',open=10.,zero_volume=False),dict(permaticker=sid,date='2026-12-01',open=11.,zero_volume=False)])
   _,status=patch.safe_wealth(p,q,row,[],[],patch.unit_contract('program-check-mixed-real-action-fixture-quotes'),buyer_role_policy=policy)
   if variant in ['buyer','same_day_dividend']:
    self.assertEqual(status.valuation_status.iloc[0],'accepted_economic_wealth',variant)
    self.assertAlmostEqual(status.exit_wealth.iloc[0],11.2 if variant=='same_day_dividend' else 11.)
   else:self.assertNotEqual(status.valuation_status.iloc[0],'accepted_economic_wealth',variant)
 def test_unsupported_role_policy_rejected(self):
  p,q,a,r=fixture()
  with self.assertRaises(ValueError):patch.safe_wealth(p,q,a,r,[],patch.unit_contract('fixture'),buyer_role_policy={'status':'accepted'})

if __name__=='__main__':unittest.main(verbosity=2)

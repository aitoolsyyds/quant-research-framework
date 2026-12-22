"""Focused regressions from the controller's independent Claude review."""
import sys
sys.dont_write_bytecode=True
import importlib.util,json
from pathlib import Path
import pandas as pd
import pipeline
from wealth_guard import score_features,unit_contract
HERE=Path(__file__).resolve().parent

def main():
 p=HERE.parent/'implementation_v1/patch.py';spec=importlib.util.spec_from_file_location('fixed_v1_patch_readonly',p);old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
 plans=pd.DataFrame([dict(period_id='202310',security_id='SHARADAR:198850',horizon_id='1m',signal_available_at='2023-09-29T20:00:01Z',expected_entry_at='2023-10-02T13:30:00Z',expected_exit_at='2023-11-01T13:30:00Z')])
 quotes=pd.DataFrame([dict(permaticker=198850,date='2023-10-02',open=94.,zero_volume=False),dict(permaticker=198850,date='2023-11-01',open=float('nan'),zero_volume=False)])
 actions=pd.DataFrame([dict(permaticker=198850,date='2023-10-05',action='dividend',value_numeric=0.2),dict(permaticker=198850,date='2023-10-13',action='acquisitioncash',value_numeric=95.)])
 rights=[dict(security_id='SHARADAR:198850',economic_event_date='2023-10-13',right_components={'type':'cash_right'},cash_USD_per_snapshot_target_unit='95')]
 bad=[{'security_id':'SHARADAR:198850','event_date':'20231013'}]
 _,s=old.safe_wealth(plans,quotes,actions,rights,bad,unit_contract('program-fixture'))
 assert s.valuation_status.iloc[0]=='accepted_economic_wealth'
 baseline={'non_ISO_exception_silently_accepted':True,'old_exit_wealth':float(s.exit_wealth.iloc[0])}
 checks={}
 for name,r,e in [('exception_non_ISO',rights,bad),('right_non_ISO',[dict(rights[0],economic_event_date='20231013')],[]),('bad_security_id',rights,[{'security_id':'SHARADAR:198850.0','event_date':'2023-10-13'}])]:
  try:pipeline.safe_wealth(plans,quotes,actions,r,e,unit_contract('program-fixture'))
  except ValueError:checks[name+'_rejected']=True
  else:raise AssertionError(name)
 for name,event,sid,isolated in [('entry_day','2023-10-02','SHARADAR:198850',True),('unrelated_security','2023-10-13','SHARADAR:123',False),('unrelated_window','2024-10-13','SHARADAR:198850',False)]:
  _,s=pipeline.safe_wealth(plans,quotes,actions,rights,[{'security_id':sid,'event_date':event}],unit_contract('program-fixture'))
  assert (s.valuation_status.iloc[0]!='accepted_economic_wealth')==isolated
  if isolated:assert pd.isna(s.exit_wealth.iloc[0])
  checks[name]=True
 features=pd.DataFrame([dict(period_id=m,security_id=f'SHARADAR:{sid}',factor_id='X',raw_value=0.1,direction=1,source_representation='raw',latest_input_available_at='2023-09-01T20:00:00Z',signal_available_at=signal) for m,sid,signal in [('202310',1,'2023-09-29T20:00:01Z'),('202310.0',2,'2023-09-29T21:00:01Z')]])
 baseline['old_score_input_rows']=len(features);baseline['old_score_output_rows']=len(old.score_features(features))
 assert baseline['old_score_output_rows']==1
 try:score_features(features)
 except ValueError:checks['noncanonical_month_rejected_before_key_clock_merge']=True
 else:raise AssertionError('noncanonical period')
 good=features.copy();good['period_id']='202310';good['signal_available_at']='2023-09-29T20:00:01Z'
 out=score_features(good);assert len(out)==2 and set(out.security_id)==set(good.security_id)
 checks['canonical_score_rows_and_keys_preserved']=True
 large=pd.concat([good.iloc[[0]].assign(security_id=f'SHARADAR:{i}') for i in range(1,1202)],ignore_index=True)
 assert len(score_features(large))==1201;checks['feature_score_interface_has_no_total_1000_row_cap']=True
 pipeline.dump(HERE/'review_regression_checks.json',{'status':'PASS_v2_REVIEW_REGRESSIONS','baseline_fixed_v1_reproduced':baseline,'checks':checks,'scope':'program fixtures only; v1 source not changed'})
 print(json.dumps({'status':'PASS','regressions':len(checks),'baseline':baseline}))
if __name__=='__main__':main()

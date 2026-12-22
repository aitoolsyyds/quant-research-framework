"""Read back engineering runs; compare whole cross-section reference, never production outcomes."""
from pathlib import Path
from decimal import Decimal
import hashlib,json,sqlite3,sys,tempfile
import numpy as np,pandas as pd
from pandas.testing import assert_frame_equal
import pipeline
from kernels import evaluate_arithmetic,LABEL_COLUMNS
HERE=Path(__file__).resolve().parent

def main():
 checks={};real=HERE/'runs/real_aapl_v5';scale=HERE/'runs/scale_fixture_v5'
 for p in [real,scale]:assert json.loads((p/'state.json').read_text())['status']=='COMPLETED_PROGRAM_PATH_ONLY'
 labels=pd.read_csv(real/'202005/labels.csv');r=labels.iloc[0]
 expected=(Decimal('132.965')/Decimal('79.438')-1)
 assert abs(Decimal(str(r.forward_return))-expected)<Decimal('1e-15') and r.label_status=='valid'
 checks['real_AAPL_decimal_wealth_to_valid_label']=True
 status=pd.read_csv(real/'202005/wealth_status.csv');assert status.normalized_shares.iloc[0]==1 and status.split_quantity_multiplier.iloc[0]==1
 routes=pd.read_csv(real/'202005/unit_routes.csv');assert set(routes.unit_route)=={'keep_already_snapshot_adjusted_dividend','metadata_or_split_evidence_no_quantity_change'}
 checks['real_dividend_type_mapped_and_split_not_repeated']=True
 metrics=pd.read_csv(real/'per_period.csv');assert metrics.rank_ic.isna().all() and metrics.gross_spread.isna().all() and metrics.n_paired.iloc[0]==1
 checks['real_case_reaches_evaluation_but_no_fake_IC']=True
 contract=json.loads((HERE/'fixture_contract.json').read_text());consumed=json.loads((scale/'consumed_sources.json').read_text())
 assert consumed['eligibility']['bytes']>2_000_000 and consumed['eligibility']['consumed_rows']==2436 and consumed['eligibility']['stream_batches']>1
 assert consumed['plans']['consumed_rows']==2402 and consumed['plans']['stream_batches']>1
 assert sum(x['labels'] for x in json.loads((scale/'denominators.json').read_text()))==2402
 checks['dataset_larger_than_1000_rows_and_2MB_is_not_capped']=True
 db=sqlite3.connect(scale/'staging.sqlite');ref_rows=[]
 for month in contract['scope']['months']:
  scores=pd.read_sql_query('SELECT * FROM scores WHERE period_id=?',db,params=(month,))
  eligible=pd.read_sql_query('SELECT period_id,security_id FROM eligibility WHERE period_id=? AND eligible=1',db,params=(month,))
  q=pd.read_sql_query('SELECT * FROM quotes',db).set_index(['permaticker','date'])
  plans=pd.read_sql_query('SELECT * FROM plans WHERE period_id=?',db,params=(month,))
  # Independently compute fixture labels by direct quote ratio; no wealth facade used for reference.
  reference=[]
  for row in plans.itertuples():
   sid=int(row.security_id.split(':')[-1]);entry=pd.Timestamp(row.expected_entry_at).strftime('%Y-%m-%d');exit=pd.Timestamp(row.expected_exit_at).strftime('%Y-%m-%d')
   present=(sid,entry) in q.index and (sid,exit) in q.index
   reference.append({'period_id':month,'security_id':row.security_id,'horizon_id':'1m','forward_return':q.loc[(sid,exit),'open']/q.loc[(sid,entry),'open']-1 if present else np.nan,'label_status':'valid' if present else 'missing_quote','return_unit':'decimal','signal_available_at':row.signal_available_at,'entry_at':row.expected_entry_at,'exit_at':row.expected_exit_at,'expected_entry_at':row.expected_entry_at,'expected_exit_at':row.expected_exit_at,'label_as_of':contract['label_as_of']})
  reference=pd.DataFrame(reference)[LABEL_COLUMNS]
  actual=pd.read_csv(scale/month/'labels.csv',dtype={'period_id':str}).sort_values('security_id')
  assert np.allclose(actual.forward_return,reference.sort_values('security_id').forward_return,equal_nan=True)
  m,g=evaluate_arithmetic(scores[['period_id','security_id','factor_id','score']],reference,eligible,contract['rules'],None,pd.DataFrame(contract['schedule']).loc[lambda x:x.period_id.eq(month),['period_id','factor_id']])
  observed=pd.read_csv(scale/month/'per_period.csv',dtype={'period_id':str})
  for col in ['rank_ic','gross_spread','n_paired','eligible_total','label_coverage','eligible_baseline']:
   assert np.allclose(m[col],observed[col],equal_nan=True),col
  assert observed.source_security_months.iloc[0]==1218 and observed.eligible_total.iloc[0]==1201
  assert set(pd.read_csv(scale/month/'groups_gross.csv').group)=={1,2,3,4,5}
  ref_rows.append({'period_id':month,'paired':int(observed.n_paired.iloc[0]),'eligible':1201,'source':1218})
 db.close();checks['streamed_labels_equal_independent_unbatched_fixture_ratios']=True
 checks['complete_month_groups_IC_coverage_equal_full_cross_section']=True
 checks['ineligible_and_missing_future_labels_retained_in_denominators']=True
 assert ref_rows[-1]['paired']==1200
 # Two explicit score sources stream to one table; rows are not silently lost at source boundaries.
 with tempfile.TemporaryDirectory(dir=HERE/'fixtures') as directory:
  temp=Path(directory);frame=pd.read_csv(HERE/'fixtures/scores.csv',dtype={'period_id':str}).head(60);refs=[]
  for number,part in enumerate([frame.iloc[:30],frame.iloc[30:]]):
   path=temp/f'scores_{number}.csv';part.to_csv(path,index=False);refs.append({'path':str(path),'bytes':path.stat().st_size,'sha256':pipeline.digest(path)})
  connection=sqlite3.connect(':memory:');receipts=pipeline.stage(connection,{'scores':refs},contract['scope'],7)
  assert connection.execute('SELECT count(*) FROM scores').fetchone()[0]==60 and len(receipts['scores']['sources'])==2
  connection.close()
 checks['multiple_bound_score_sources_preserve_all_rows_across_chunks']=True
 # Inherited source digest is validated without byte-hashing the >2MB dataset again.
 pipeline.check_source(contract['inputs']['eligibility']);checks['inherited_receipt_admits_large_source']=True
 for bad in ['formal']:
  c=dict(contract,mode=bad)
  try:pipeline.authorize(c)
  except ValueError as e:assert 'WAIT_D' in str(e)
  else:raise AssertionError('formal unfreezed run must refuse')
 checks['formal_results_wait_D_and_controller_freeze']=True
 from pipeline import normalize_actions
 dictionary=pd.read_csv(contract['unit_dictionary']['path']).set_index('action').to_dict('index')
 div=pd.read_csv(HERE/'real_case_inputs/actions.csv');div=div.loc[div.action.eq('dividend')].copy();div['value_numeric']=-1.
 normalized=normalize_actions(div,[],dictionary)
 from wealth_guard import safe_wealth,unit_contract
 p=pd.read_csv(HERE/'real_case_inputs/plans.csv',dtype={'period_id':str});q=pd.read_csv(HERE/'real_case_inputs/quotes.csv')
 _,invalid=safe_wealth(p,q,normalized[pipeline.COLUMNS['actions']],[],[],unit_contract('negative_dividend_program_perturbation'),buyer_role_policy=json.loads((HERE.parent/'implementation_v1/buyer_role_policy.json').read_text()))
 assert invalid.valuation_status.iloc[0]!='accepted_economic_wealth' and pd.isna(invalid.exit_wealth.iloc[0])
 checks['typed_dividend_mapping_preserves_invalid_value_isolation']=True
 # Missing-tail diagnostic is an assumption-only output, never label imputation.
 from kernels import form_groups
 artificial_scores=pd.DataFrame({'period_id':['201901','201901'],'security_id':['SHARADAR:1','SHARADAR:2'],'factor_id':['PROGRAM','PROGRAM'],'score':[0.25,1.]})
 artificial_labels=pd.DataFrame({'period_id':['201901','201901'],'security_id':['SHARADAR:1','SHARADAR:2'],'horizon_id':['1m','1m'],'forward_return':[0.1,np.nan],'label_status':['valid','action_unresolved']})
 formed=form_groups(artificial_scores,2,'block_spread')
 d,stress=pipeline.group_diagnostics(formed,artificial_labels,{'horizon_ids':['1m'],'group_count':2,'min_group_labels':1})
 assert d.terminal_action_missing.sum()==1 and stress.assigned_missing_rows.iloc[0]==1 and abs(stress.scenario_gross_spread.iloc[0]+1.1)<1e-12
 assert pd.isna(artificial_labels.forward_return.iloc[1])
 checks['tail_missing_reasons_and_assumption_scenario_leave_labels_unchanged']=True
 # Validate real full-scale source references with footer/small receipt checks only.
 full=json.loads((HERE/'full_prepare_contract.json').read_text())
 assert full['mode']=='prepare' and len(full['scope']['months'])==192
 for role_sources in full['inputs'].values():
  for source in (role_sources if isinstance(role_sources,list) else [role_sources]):pipeline.check_source(source)
 checks['actual_full_scale_prepare_refs_validate_without_running_full_data']=True
 # Old fixed implementation stays byte-identical.
 old=HERE.parent/'implementation_v1';manifest=json.loads((old/'runnable_patch_manifest.json').read_text())
 assert all(pipeline.digest(r['path'])==r['sha256'] for r in manifest['files'])
 checks['fixed_v1_files_unchanged']=True
 pipeline.dump(HERE/'behavior_checks.json',{'status':'PASS_ENGINEERING_INTEGRATION_ONLY','checks':checks,'fixture_scale':ref_rows,'real_case_decimal_expected':str(expected),'IC_scope':'artificial mechanism fixture only; actual case yields insufficient sample','not_run':['full real-data label build','formal IC/groups','final historical reveal','D factor numeric acceptance'],'command':f'{sys.executable} {HERE}/verify_integration.py'})
 print(json.dumps({'status':'PASS','checks':len(checks),'fixture_labels':2402,'real_labels':1},ensure_ascii=False))
if __name__=='__main__':main()

"""Producer readback. Labels are read only here after export, never to choose emitted scores."""
from pathlib import Path
from decimal import Decimal
import argparse,json,sys
import numpy as np,pandas as pd,pyarrow.parquet as pq
from export_scores import ROOT,R,D,BASE,CALENDAR,FORMAL,SOURCE_COLUMNS,CANONICAL_COLUMNS,COMPAT_COLUMNS,load_sources,aware,sha,ref,dump
RUN=ROOT.parent/'implementation_v2/runs/first_pair_native_2010_2025_v1'

def verify(export_dir):
 export_dir=Path(export_dir).resolve()
 if not export_dir.is_relative_to(ROOT):raise ValueError('verification export outside exclusive handoff directory')
 audit=ROOT/'audit';audit.mkdir(exist_ok=True)
 manifest=json.loads((export_dir/'manifest.json').read_text());scores,schedule,counts,specs=load_sources()
 inputs=json.loads((export_dir/'input_bindings.json').read_text())
 for item in inputs.values():assert sha(item['path'])==item['sha256']
 assert sha(manifest['producer_code']['path'])==manifest['producer_code']['sha256']
 batches={};rows=0;batch_checks=[]
 for batch in manifest['batches']:
  assert sha(batch['metadata']['path'])==batch['metadata']['sha256']
  meta=json.loads(Path(batch['metadata']['path']).read_text());folder=Path(batch['metadata']['path']).parent
  for entry in meta['files'].values():assert sha(entry['path'])==entry['sha256']
  c=pd.read_csv(folder/'scores.csv',dtype={'period_id':str,'security_id':str,'factor_id':str})
  compat=pd.read_csv(folder/'signals_minimal.csv',dtype={'symbol':str})
  assert c.columns.tolist()==CANONICAL_COLUMNS and compat.columns.tolist()==COMPAT_COLUMNS
  assert not c.duplicated(['period_id','security_id','factor_id']).any()
  assert np.isfinite(c.score).all() and ((c.score>0)&(c.score<=1)).all()
  expected=scores.loc[scores.period_id.eq(meta['period_id'])&scores.factor_id.eq(meta['factor_id'])].sort_values('security_id').reset_index(drop=True)
  assert len(c)==len(expected)==meta['rows'] and c.security_id.equals(expected.security_id)
  assert np.array_equal(c.score.to_numpy(),expected.score.to_numpy())
  assert c.signal_available_at.equals(expected.signal_available_at)
  assert c.definition_version.eq(specs['factors'][meta['factor_id']]['definition_version']).all()
  assert compat.symbol.equals(c.security_id) and compat.signal_available_at.equals(c.signal_available_at) and np.array_equal(compat.score,c.score)
  assert meta['symbol_projection']=='STABLE_ID_NOT_HISTORICAL_TICKER' and meta['consumer_acceptance']=='WAIT'
  assert aware(c.signal_available_at).lt(pd.Timestamp(meta['earliest_execution_at'])).all()
  assert meta['eligible_without_valid_score']==meta['eligible_denominator']-len(c)>=0
  key=(meta['period_id'],meta['factor_id']);assert key not in batches;batches[key]=(c,meta)
  batch_checks.append({'period_id':key[0],'factor_id':key[1],'rows':len(c),'unique_finite_keys_scores_times':'PASS','exact_D_score_bits':'PASS','minimal_stable_ID_projection':'PASS'})
  rows+=len(c)
 assert rows==865408 and len(batches)==384 and set(batches)==set(zip(schedule.period_id,schedule.factor_id))
 # Compare every formal run score-only batch, independently of its future label status.
 no_future_label=0;retained_examples=[];c_run_score_rows=0
 retention_counts=[]
 for period in sorted(schedule.period_id.unique()):
  old=pd.read_csv(RUN/period/'score_only.csv',dtype={'period_id':str,'security_id':str,'factor_id':str})
  labels=pd.read_csv(RUN/period/'labels.csv',usecols=['security_id','horizon_id','label_status'])
  for factor,group in old.groupby('factor_id'):
   actual,meta=batches[(period,factor)];group=group.sort_values('security_id').reset_index(drop=True)
   assert len(group)==len(actual) and group.security_id.equals(actual.security_id) and np.array_equal(group.score,actual.score)
   assert (aware(group.signal_available_at).to_numpy()==aware(actual.signal_available_at).to_numpy()).all()
   c_run_score_rows+=len(group)
   for horizon,answer in labels.groupby('horizon_id'):
    missing=answer.loc[answer.label_status.ne('valid')]
    paired=group[['security_id','score']].merge(missing,on='security_id',how='inner',validate='one_to_one')
    assert set(paired.security_id)<=set(actual.security_id)
    no_future_label+=len(paired)
    retention_counts.append({'period_id':period,'factor_id':factor,'horizon_id':horizon,'valid_scores_with_nonvalid_future_label_preserved':len(paired)})
    if len(retained_examples)<12 and not paired.empty:
     z=paired.iloc[0];retained_examples.append({'period_id':period,'factor_id':factor,'horizon_id':horizon,'security_id':z.security_id,'score':float(z.score),'audit_only_future_label_status':z.label_status,'exported':True})
 assert c_run_score_rows==rows and no_future_label>0
 dump(audit/'label_independence_audit.json',{'status':'PASS_ALL_VALID_SCORES_PRESERVED','location_scope':'audit only, never consumer signal/metadata input','all_C_score_only_rows_compared':c_run_score_rows,'score_horizon_pairs_with_nonvalid_future_labels_preserved':no_future_label,'examples':retained_examples,'per_batch_horizon_counts':retention_counts,'export_function_reads_labels':False})
 # Independent next-session search checks plus frozen plan entries for every month.
 calendar=pd.read_csv(CALENDAR);calendar['open']=pd.to_datetime(calendar.open,utc=True)
 for (period,factor),(c,meta) in batches.items():
  signal=pd.Timestamp(meta['signal_available_at']);expected=calendar.loc[calendar.open.gt(signal)].open.min()
  assert expected==pd.Timestamp(meta['earliest_execution_at'])
 for period in sorted(schedule.period_id.unique()):
  plan=pd.read_csv(RUN/period/'labels.csv',usecols=['expected_entry_at']);floor=pd.to_datetime(plan.expected_entry_at,utc=True).unique()
  assert len(floor)==1 and all(pd.Timestamp(batches[(period,f)][1]['earliest_execution_at'])==pd.Timestamp(floor[0]) for f in specs['factors'])
 examples=[]
 for period,kind,expected in [('202105','Memorial_Day_weekend_after_month_end','2021-06-01T13:30:00+00:00'),('202106','ordinary_next_session','2021-07-01T13:30:00+00:00')]:
  c,meta=batches[(period,'Mom12m')];assert pd.Timestamp(meta['earliest_execution_at'])==pd.Timestamp(expected)
  if period=='202105':assert not calendar.session_date.eq('2021-05-31').any()
  examples.append({'period_id':period,'case':kind,'signal_available_at':meta['signal_available_at'],'signal_New_York':pd.Timestamp(meta['signal_available_at']).tz_convert('America/New_York').isoformat(),'earliest_execution_at':meta['earliest_execution_at'],'execution_New_York':pd.Timestamp(meta['earliest_execution_at']).tz_convert('America/New_York').isoformat(),'frozen_label_plan_entry_match':True,'status':'PASS'})
 dump(audit/'calendar_examples.json',{'status':'PASS_ALL_384_BATCHES_AND_TWO_EXAMPLES','calendar':ref(CALENDAR),'examples':examples})
 # Small genuine-score cross-checks from already accepted independent input arithmetic.
 baseline_path=D/'independent_numeric_checks.json';baseline=json.loads(baseline_path.read_text())
 sample=pq.read_table(D/'feature_interface_sample.parquet').to_pandas();examples=[]
 for factor in ['Mom12m','AssetGrowth']:
  for period in ['201905','201906','202002']:
   picked=0
   for record in baseline['real_samples']:
    if record['factor_id']!=factor or record['period_id']!=period or record.get('independent_raw') is None or not record['passed']:continue
    row=sample.loc[sample.factor_id.eq(factor)&sample.period_id.eq(period)&sample.security_id.eq(record['security_id'])]
    if len(row)!=1 or not row.eligible.iloc[0] or not np.isfinite(row.score.iloc[0]):continue
    row=row.iloc[0];reference=record['reference']
    raw=Decimal(reference['last_closeadj'])/Decimal(reference['first_closeadj'])-1 if factor=='Mom12m' else Decimal(reference['current_assets'])/Decimal(reference['prior_assets'])-1
    exported=batches[(period,factor)][0].set_index('security_id').loc[record['security_id']]
    assert abs(float(raw)-row.raw_value)<1e-12 and abs(row.raw_value*row.direction-row.oriented_value)<1e-12
    assert pd.Timestamp(row.latest_input_available_at)<=pd.Timestamp(exported.signal_available_at)
    error=abs(float(exported.score)-float(row.score));assert error<1e-15
    examples.append({'factor_id':factor,'period_id':period,'security_id':record['security_id'],'independent_input_ratio_decimal':str(raw),'accepted_raw':float(row.raw_value),'raw_direction':int(row.direction),'sample_score':float(row.score),'export_score':float(exported.score),'score_absolute_error':error,'latest_input_available_at':pd.Timestamp(row.latest_input_available_at).isoformat(),'signal_available_at':exported.signal_available_at,'status':'PASS_TRUNCATED_INPUT_SMALL_CASE_AND_ACCEPTED_SCORE_REFERENCE','scope':'no whole-pool recomputation; percentile reference uses D prior independent all-score acceptance'})
    picked+=1
    if picked==2:break
 assert len(examples)==12
 dump(audit/'real_score_crosschecks.json',{'status':'PASS_12_REAL_SCORE_EXAMPLES','prior_independent_baseline':ref(baseline_path),'accepted_sample':ref(D/'feature_interface_sample.parquet'),'examples':examples,'new_full_pool_ranking_or_factor_calculation':False})
 consumer={'status':'WAIT_CONSUMER_JOINT_ACCEPTANCE','observed_sources':[{'path':str(R/'momentum.py'),'finding':'synthetic sender only; make_signals/attach_labels/measure/main, no genuine receiving engine invoked','sha256':sha(R/'momentum.py')},{'path':str(BASE/'Investment_OS_2.0/docs/IMPLEMENTATION_STATUS.md'),'finding':'frontend prototype; target allocation/order/fill/ledger not integrated','sha256':sha(BASE/'Investment_OS_2.0/docs/IMPLEMENTATION_STATUS.md')}],'search_scope':'current workspace Python entrypoints plus Investment_OS status; no external teammate systems inspected or contacted','actual_consumer_run':False,'producer_CSV_readback_is_not_consumer_acceptance':True,'pending':['accept SHARADAR stable ID or supply historical ticker mapping','complete/empty/missing receipt actions','expiry and stale-score use','Top-K/tie/constraint rules if adopted','holdings missing score/exits/suspension','next-session execution, costs, actual positions/order/ledger']}
 dump(audit/'consumer_status.json',consumer)
 dump(audit/'batch_readback.json',{'status':'PASS_PRODUCER_READBACK_ONLY','batches':batch_checks,'rows':rows,'factor_rows':manifest['factor_rows'],'checks':['all 384 scheduled batches present','all 865408 rows and exact native keys/score bits retained','canonical and three-column compatibility schemas exact; no future fields','timestamps aware and strict next-session execution floors','D source equals all C formal score-only exports','valid scores retained despite missing future labels','holiday and ordinary next-session mappings','12 real prior-baseline score examples'],'consumer_acceptance':'WAIT','producer_does_not_adopt_factors':True})
 final={'status':'PASS_PRODUCER_HANDOFF_WAIT_CONSUMER','export_directory':str(export_dir),'export_manifest':ref(export_dir/'manifest.json'),'canonical_batches':384,'minimal_compatibility_batches':384,'score_rows':rows,'factor_rows':manifest['factor_rows'],'audit_files':[ref(p) for p in sorted(audit.iterdir()) if p.is_file()],'code':[ref(ROOT/'export_scores.py'),ref(Path(__file__))],'command':f'{sys.executable} {Path(__file__)} --export-dir {export_dir}','limits':['symbol column is stable SHARADAR ID, not historical exchange ticker','receiver namespace/validity/empty and missing batch policy not accepted','research scores only, no adopted strategy/weights/orders','no raw history/wealth/full-pool recomputation']}
 dump(ROOT/'handoff_manifest.json',final)
 print(json.dumps({'status':final['status'],'batches':384,'rows':rows,'retained_nonvalid_label_score_horizon_pairs':no_future_label,'real_score_examples':len(examples)},ensure_ascii=False))
if __name__=='__main__':
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--export-dir',type=Path,default=ROOT/'export');args=parser.parse_args();verify(args.export_dir)

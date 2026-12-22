"""Independent full-key/asof verification,ordinal raw-source samples,and reader guards."""
import hashlib,json,math,sys
from decimal import Decimal
from pathlib import Path
import numpy as np,pandas as pd,pyarrow.parquet as pq
from reader import read_vendor_size
from build_panel import finalize_panel
from preflight import OUT,SOURCE,MASTER,put,sha
checks={}
def check(n,b):assert bool(b),n;checks[n]=True

def main():
 m=json.loads((OUT/'run_manifest.json').read_text());pf=json.loads((OUT/'preflight.json').read_text());policy=json.loads((OUT/'policy.json').read_text())
 panel=read_vendor_size();keys=pd.read_parquet(OUT/'target_keys.parquet');M=keys.score_month.nunique();ids=np.array(sorted(keys.permaticker.unique()))
 check('exact_canonical_key_order',panel[['key_index','score_month','permaticker','security_id','score_at']].equals(keys[['key_index','score_month','permaticker','security_id','score_at']]))
 check('all489882keys_unique',len(panel)==489882 and not panel.duplicated(['security_id','score_month']).any())
 check('all6077nativeIDs',panel.permaticker.nunique()==6077)
 check('source_projection_read_accounting',m['counters']['source_rows']==40067363 and m['counters']['known_master_rows']+m['counters']['unmapped_ticker_rows']==40067363)
 check('target_filter_accounting',m['counters']['ever_target_rows']==m['counters']['candidate_rows']+m['counters']['after_last_score_rows']+m['counters']['bad_target_date_rows']+m['counters']['non_session_target_rows'])
 check('two_scan_attempts_disclosed',m['source_scan_count']==2 and (OUT/'attempt1_failure_manifest.json').exists())
 cp=pd.read_parquet(OUT/'latest_interval_checkpoint.parquet');check('checkpoint_bound',sha(OUT/'latest_interval_checkpoint.parquet')==m['checkpoint_sha256'])
 cp['permaticker']=ids[cp.cell_index.to_numpy()//M]
 # Different bulk pandas asof method checks every final choice against all retained source intervals.
 left=panel[['key_index','permaticker','score_at']].sort_values('score_at')
 right=cp[['permaticker','source_row_id','available_at','marketcap_numeric','marketcap_source_millions','source_day']].sort_values('available_at')
 left['score_at']=left.score_at.dt.as_unit('ns');right['available_at']=right.available_at.dt.as_unit('ns')
 joined=pd.merge_asof(left,right,left_on='score_at',right_on='available_at',by='permaticker',direction='backward',allow_exact_matches=True).sort_values('key_index').reset_index(drop=True)
 has=panel.source_row_id.notna().to_numpy();check('independent_asof_missing_keys',np.array_equal(has,joined.source_row_id.notna()))
 check('independent_asof_all_source_ordinals',np.array_equal(panel.loc[has,'source_row_id'].astype('int64'),joined.loc[has,'source_row_id'].astype('int64')))
 check('independent_asof_all_source_dates',np.array_equal(panel.loc[has,'source_date'].to_numpy(dtype='datetime64[D]'),joined.loc[has,'source_day'].to_numpy().astype('int64').astype('datetime64[D]')))
 cal=pd.read_csv(pf['calendar']).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
 realclocks=cal.assign(month=cal.session_date.dt.year*100+cal.session_date.dt.month).groupby('month').close_at.max()
 check('canonical_actual_clock_plus1sec',panel.score_at.eq(panel.score_month.map(realclocks)+pd.Timedelta(seconds=1)).all())
 lookup=cal.set_index('session_date').close_at
 expected=panel.loc[has,'source_date'].map(cal.set_index('session_date').close_at.shift(-1))
 check('all_source_available_actual_next_session',np.array_equal(panel.loc[has,'source_available_at'].astype('int64'),expected.dt.as_unit('ns').astype('int64')))
 # Session indices compute all observed ages independently of the builder's state carry.
 date_index=pd.Series(np.arange(len(cal)),index=cal.session_date)
 scoreidx=panel.score_month.map(cal.assign(month=cal.session_date.dt.year*100+cal.session_date.dt.month,index=np.arange(len(cal))).groupby('month')['index'].max())
 ages=scoreidx[has].to_numpy()-panel.loc[has,'source_date'].map(date_index).to_numpy()
 check('all_age_counts',np.array_equal(ages,panel.loc[has,'source_age_sessions'].astype('int64')))
 check('all_ten_session_budget_flags',panel.within_stale_budget.eq(panel.source_row_id.notna() & panel.source_age_sessions.le(10).fillna(False)).all())
 values=panel.vendor_reported_marketcap_snapshot_USD;good=values.notna();check('all_valid_time_and_age',panel.loc[good,'source_available_at'].le(panel.loc[good,'score_at']).all() and panel.loc[good,'source_age_sessions'].between(1,10).all())
 numbers=pd.to_numeric(panel.source_marketcap_millions,errors='coerce').to_numpy(dtype='float64',na_value=np.nan)
 check('all_numeric_unit_conversion',np.allclose(values[good],numbers[good]*1e6,rtol=1e-12,atol=1e-6))
 check('latest_invalid_remains_missing',panel.loc[panel.missing_reason.eq('INVALID_VENDOR_MARKETCAP'),'vendor_reported_marketcap_snapshot_USD'].isna().all())
 check('reason_funnel_exact',panel.missing_reason.value_counts().to_dict()=={'':480622,'NO_AVAILABLE_SOURCE_ROW':9140,'SOURCE_ROW_STALE':70,'INVALID_VENDOR_MARKETCAP':50})
 check('no_unknown_zero_fill',not values.fillna(-1).eq(0).any() and panel.loc[~good,'missing_reason'].ne('').all())
 check('unknown_industry_null',panel.historical_industry.isna().all() and not panel.strict_PIT_vintage_verified.any())
 check('late_lastupdated_flags',panel.late_lastupdated_warning.eq(panel.source_row_id.notna()&panel.source_lastupdated.gt(panel.score_at.dt.tz_localize(None).dt.normalize())).all())
 # Every physical source batch has both a persisted sample readback and a count receipt.
 receipts=sorted((OUT/'batch_receipts').glob('*.json'));check('all327_batch_receipts',len(receipts)==327)
 count=0;witnessrows=0
 for path in receipts:
  rec=json.loads(path.read_text());count+=rec['source_rows'];sample=Path(rec['sample_file'])
  assert rec['parquet_sample_readback']=='PASS' and sha(sample)==rec['sample_sha256'];witnessrows+=pq.ParquetFile(sample).metadata.num_rows
 check('batch_readbacks_and_total',count==40067363 and witnessrows<=327*16)
 master=pd.read_csv(MASTER,keep_default_na=False);native=master.set_index('ticker').permaticker
 # Bounded original source ordinal readback;not another full source scan.
 chosen=[]
 for month in [201001,201508,202008,202512]:
  for pid in [199059,198508,195146]:
   row=panel.loc[panel.score_month.eq(month)&panel.permaticker.eq(pid)]
   if len(row) and pd.notna(row.vendor_reported_marketcap_snapshot_USD.iloc[0]):chosen.append(row.iloc[0])
 for reason in ['SOURCE_ROW_STALE','INVALID_VENDOR_MARKETCAP']:
  row=panel.loc[panel.missing_reason.eq(reason)].iloc[0];chosen.append(row)
 f=pq.ParquetFile(SOURCE);ends=np.cumsum([f.metadata.row_group(i).num_rows for i in range(f.num_row_groups)]);cache={};samples=[]
 for row in chosen:
  ordinal=int(row.source_row_id);group=int(np.searchsorted(ends,ordinal,side='right'));offset=ordinal-(0 if group==0 else int(ends[group-1]))
  if group not in cache:cache[group]=f.read_row_group(group,columns=policy['source_projection'])
  source=cache[group].slice(offset,1).to_pylist()[0]
  assert int(native.loc[source['ticker']])==row.permaticker and source['ticker']==row.source_ticker
  assert pd.Timestamp(source['date'])==row.source_date and source['marketcap']==row.source_marketcap_millions
  expectedtime=cal.loc[cal.session_date.gt(pd.Timestamp(source['date'])),'close_at'].iloc[0]
  assert expectedtime==row.source_available_at<=row.score_at
  expectedvalue=None
  if pd.notna(row.vendor_reported_marketcap_snapshot_USD):
   expectedvalue=str(Decimal(source['marketcap'])*1000000)
   assert math.isclose(float(expectedvalue),row.vendor_reported_marketcap_snapshot_USD,rel_tol=1e-12,abs_tol=1e-6)
  samples.append({'security_id':row.security_id,'score_month':int(row.score_month),'score_at':str(row.score_at),'source_row_id':ordinal,'raw_source':source,'expected_available_at':str(expectedtime),
    'expected_USD':expectedvalue,'actual_USD':None if pd.isna(row.vendor_reported_marketcap_snapshot_USD) else float(row.vendor_reported_marketcap_snapshot_USD),'reason':row.missing_reason,'status':'PASS'})
 # At least one real invalid latest source has an older positive retained row;no fallback occurs.
 nofallback=None
 for item in panel.loc[panel.missing_reason.eq('INVALID_VENDOR_MARKETCAP')].itertuples():
  previous=cp.loc[cp.permaticker.eq(item.permaticker)&cp.available_at.lt(item.source_available_at)&cp.marketcap_numeric.gt(0)].sort_values('available_at')
  if not previous.empty:
   nofallback={'security_id':item.security_id,'score_month':int(item.score_month),'latest_raw':str(item.source_marketcap_millions),'latest_available_at':str(item.source_available_at),
      'older_positive_raw':str(previous.iloc[-1].marketcap_source_millions),'older_available_at':str(previous.iloc[-1].available_at),'actual_value_missing':bool(pd.isna(item.vendor_reported_marketcap_snapshot_USD))};break
 check('real_latest_invalid_no_fallback',nofallback is not None and nofallback['actual_value_missing'])
 put(OUT/'real_no_fallback_example.json',nofallback)
 check('bounded_original_source_samples',len(samples)>=12)
 put(OUT/'independent_source_samples.json',samples)
 # Real source clock boundary and10/11 session budget;no new universe generated.
 row=chosen[0];obs=pd.Timestamp(row.source_date);time=row.source_available_at
 clocks=[time-pd.Timedelta(seconds=1),time,time+pd.Timedelta(seconds=1)]
 boundary_left=pd.DataFrame({'clock':pd.to_datetime(clocks,utc=True).as_unit('ns')})
 boundary_right=pd.DataFrame({'available_at':pd.to_datetime([time],utc=True).as_unit('ns'),'source_row_id':[int(row.source_row_id)]})
 boundary_join=pd.merge_asof(boundary_left,boundary_right,left_on='clock',right_on='available_at',direction='backward')
 actual=boundary_join.source_row_id.notna().tolist();check('real_before_at_after_gate',actual==[False,True,True])
 obsposition=int(date_index.loc[obs]);boundary=[]
 for age in [10,11]:
  clock=cal.iloc[obsposition+age].close_at+pd.Timedelta(seconds=1)
  fixture_keys=keys.loc[keys.key_index.eq(int(row.key_index))].copy();fixture_keys['score_at']=clock
  fixture_ids=np.array([int(row.permaticker)]);fixture_months=np.array([int(row.score_month)]);fixture_days=cal.session_date.to_numpy(dtype='datetime64[D]').astype('int64')
  observed=int(obs.to_datetime64().astype('datetime64[D]').astype('int64'));updated=int(pd.Timestamp(row.source_lastupdated).to_datetime64().astype('datetime64[D]').astype('int64'))
  fixture=finalize_panel(fixture_keys,fixture_ids,fixture_months,np.array([obsposition+age]),fixture_days,np.array([observed]),np.array([int(row.source_row_id)]),
     np.array([updated]),np.array([time.as_unit('ns').value]),np.array([float(row.source_marketcap_millions)]),np.array([str(row.source_marketcap_millions)],dtype=object),policy,master)
  got=fixture.vendor_reported_marketcap_snapshot_USD.notna().iloc[0]
  check('actual_finalizer_age_boundary_'+str(age),bool(got)==(age==10))
  boundary.append({'fixture_type':'REAL_SOURCE_ARTIFICIAL_UNIT_CLOCK_NOT_QUALIFICATION','age_sessions':age,'clock':str(clock),'actual_value_present':bool(got),'reason':fixture.missing_reason.iloc[0]})
 put(OUT/'time_boundary_checks.json',{'actual_source_key':row.security_id,'source_date':str(obs),'available_at':str(time),'before_at_after_allowed':actual,'ten_eleven_session_boundary':boundary,'not_delayed_universe_generation':True})
 guarddir=OUT/'incomplete_guard_fixture';guarddir.mkdir(exist_ok=True);put(guarddir/'run_manifest.json',{'status':'INCOMPLETE_FAILED','source_scan_complete':True,'data_complete':False})
 try:read_vendor_size(root=guarddir)
 except ValueError:check('source_complete_not_consumable_guard',True)
 else:raise AssertionError('incomplete input accepted')
 try:read_vendor_size(permaticker=196290.5)
 except ValueError:check('fractional_ID_read_rejected',True)
 else:raise AssertionError('fractional ID accepted')
 projected=read_vendor_size(score_month=201001,permaticker='199059',columns=['source_date']);check('readonly_filtered_interface',len(projected)==1 and 'source_date' in projected)
 check('policy_bytes_unchanged',sha(OUT/'policy.json')==pf['policy_sha256'])
 check('all_prior_B_frozen',all(sha(p)==h for p,h in json.loads((OUT/'prior_frozen_bindings.json').read_text()).items()))
 check('source_stat_unchanged',SOURCE.stat().st_size==pf['source']['bytes'] and SOURCE.stat().st_mtime_ns==pf['source']['mtime_ns'])
 result={'status':'PASS','checks':checks,'total_checks':len(checks),'panel_rows':len(panel),'numeric_rows':int(good.sum()),'missing_counts':panel.missing_reason.value_counts().to_dict(),
  'asof_reference':'bulk pandas merge_asof backward over all532028 retained interval cells,not dense carry implementation','original_source_sample_rows':len(samples),'original_source_sample_rowgroups':len(cache),
  'additional_original_source_rows_for_sample':sum(len(x) for x in cache.values()),'no_additional_full_source_scan':True,'batch_sample_rows':witnessrows,'readonly_interface':'PASS','effect_research':False}
 put(OUT/'validation.json',result);print(json.dumps({'status':'PASS','checks':len(checks),'rows':len(panel),'numeric':int(good.sum()),'raw_samples':len(samples)}))
if __name__=='__main__':main()

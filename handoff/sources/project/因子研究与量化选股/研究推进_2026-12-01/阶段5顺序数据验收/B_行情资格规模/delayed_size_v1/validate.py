"""Independent backward-asof selection versus matrix+increment builder,actual units/clocks,local guards."""
import json,datetime,tempfile,subprocess,shlex,os
from decimal import Decimal
from pathlib import Path
import numpy as np,pandas as pd,pyarrow.parquet as pq
from preflight import OUT,OLD,inputs,read,put,sha,event
from build_panel import render
from reader import read_delayed_size
checks={}
def check(name,value):assert bool(value),name;checks[name]='PASS'
def main():
 state=read(OUT/'run_manifest.json');assert state['status']=='INCOMPLETE_PENDING_VALIDATION';policy=read(OUT/'policy.json');e,keys,cal=inputs();p=pd.read_parquet(OUT/'vendor_size_delayed_panel.parquet');pf=read(OUT/'preflight.json')
 check('full_actual_delayed_keys',len(p)==489677 and not p.duplicated(['security_id','score_month']).any() and p[['security_id','score_month','score_at']].equals(keys[['security_id','score_month','score_at']]))
 check('native_class_keys',p.security_id.eq('SHARADAR:'+p.permaticker.astype(str)).all())
 oldkeys=pd.read_parquet(OLD/'target_keys.parquet');ids=np.sort(oldkeys.permaticker.unique());months=np.sort(oldkeys.score_month.unique());cp=pd.read_parquet(OLD/'latest_interval_checkpoint.parquet');cp['permaticker']=ids[cp.cell_index.to_numpy()//192]
 cp['source_date']=pd.to_datetime(cp.source_day,unit='D');cp['source_available_at']=cp.source_date.map(cal.set_index('session_date').close_at.shift(-1)).dt.as_unit('ns');check('checkpoint_actual_availability',cp.source_available_at.equals(cp.available_at.dt.as_unit('ns')))
 delta=pq.read_table(sorted((OUT/'delta_parts').glob('*.parquet'))).to_pandas();delta['source_date']=pd.to_datetime(delta.source_date_raw);delta['source_available_at']=delta.source_date.map(cal.set_index('session_date').close_at.shift(-1)).dt.as_unit('ns')
 cp=cp.rename(columns={'marketcap_source_millions':'source_marketcap_millions'});fields=['permaticker','source_row_id','source_date','source_available_at','source_marketcap_millions']
 pool=pd.concat([cp[fields],delta[fields]],ignore_index=True)
 overlap=pool.loc[pool.duplicated(['permaticker','source_row_id'],keep=False)].copy()
 check('duplicate_provenance_same_source_value',not overlap.groupby(['permaticker','source_row_id']).source_marketcap_millions.nunique(dropna=False).gt(1).any())
 pool=pool.drop_duplicates(['permaticker','source_row_id']).sort_values('source_available_at');left=keys[['permaticker','score_at']].reset_index(names='key_index').sort_values('score_at')
 left['permaticker']=left.permaticker.astype('int64');pool['permaticker']=pool.permaticker.astype('int64')
 independent=pd.merge_asof(left,pool,left_on='score_at',right_on='source_available_at',by='permaticker',direction='backward',allow_exact_matches=True).sort_values('key_index').reset_index(drop=True)
 check('all489677_latest_source_ordinals_independent_asof',np.array_equal(independent.source_row_id.fillna(-1).to_numpy(dtype='int64'),p.source_row_id.fillna(-1).to_numpy(dtype='int64')))
 check('all_original_raw_values_match',independent.source_marketcap_millions.fillna('NO_SOURCE').equals(p.source_marketcap_millions.fillna('NO_SOURCE')))
 check('all_selected_dates_match',independent.source_date.equals(p.source_date));has=p.source_row_id.notna();check('all_available_by_actual_clock',p.loc[has,'source_available_at'].le(p.loc[has,'score_at']).all())
 days=cal.session_date.to_numpy(dtype='datetime64[D]');obs=np.searchsorted(days,p.source_date.to_numpy(dtype='datetime64[D]'),side='right')-1;score=np.searchsorted(days,p.score_at.dt.tz_convert('America/New_York').dt.tz_localize(None).to_numpy(dtype='datetime64[D]'),side='right')-1
 age=score-obs;check('all_actual_session_ages',np.array_equal(p.source_age_sessions[has].to_numpy(dtype='int64'),age[has]))
 number=pd.to_numeric(p.source_marketcap_millions,errors='coerce').to_numpy(dtype='float64');good=np.isfinite(number)&(number>0);budget=has.to_numpy()&(age<=10);usable=good&budget
 expected=np.where(usable,number*1000000,np.nan);check('all_unit_and_null_values',np.allclose(p.vendor_reported_marketcap_snapshot_USD,expected,rtol=1e-13,atol=1e-8,equal_nan=True))
 reasons=np.where(~has,'NO_AVAILABLE_SOURCE_ROW',np.where(~budget,'SOURCE_ROW_STALE',np.where(~good,'INVALID_VENDOR_MARKETCAP','')));check('all_missing_reasons',np.array_equal(reasons,p.missing_reason))
 late=p.source_lastupdated.gt(p.score_at.dt.tz_localize(None).dt.normalize()).fillna(False);check('all_late_update_warnings',late.equals(p.late_lastupdated_warning))
 check('no_strict_vintage_or_exact_ME_claim',not p.strict_PIT_vintage_verified.any() and p.historical_industry.isna().all())
 check('delta_only_newly_available_target_dates',len(delta)==480540 and p.source_selection_changed_vs_canonical_checkpoint.sum()==480540 and p.loc[p.selection_origin.eq('NEWLY_AVAILABLE_DATE'),'source_available_at'].gt(p.loc[p.selection_origin.eq('NEWLY_AVAILABLE_DATE'),'canonical_score_at']).all())
 # Original canonical outputs differ in membership:201added406removed,never compare different key populations as one.
 original=pd.read_parquet(OLD/'vendor_size_panel.parquet');joined=p.merge(original[['score_month','permaticker','source_row_id','vendor_reported_marketcap_snapshot_USD']],on=['score_month','permaticker'],how='left',suffixes=('','_original'),indicator=True)
 shared=joined._merge.eq('both');changed=shared&joined.source_row_id.fillna(-1).ne(joined.source_row_id_original.fillna(-1));keydiff=p[['score_month','permaticker']].merge(original[['score_month','permaticker']],on=['score_month','permaticker'],how='outer',indicator=True)._merge.value_counts().to_dict()
 check('new_old_population_differences',keydiff.get('left_only')==201 and keydiff.get('right_only')==406 and keydiff.get('both')==489476)
 diff=joined.assign(shared_original_key=shared,source_changed_on_shared_key=changed).groupby('score_month').agg(delayed_keys=('permaticker','size'),shared_original_keys=('shared_original_key','sum'),source_changed_shared=('source_changed_on_shared_key','sum'),value_available=('vendor_reported_marketcap_snapshot_USD','count'));diff.to_csv(OUT/'monthly_old_new_comparison.csv')
 # Actual original row-ordinal checks include changed,unchanged,invalid,stale and early/late periods.
 witnesses=pd.concat([p.loc[p.source_selection_changed_vs_canonical_checkpoint].iloc[[0,100000,250000,450000]],p.loc[~p.source_selection_changed_vs_canonical_checkpoint&p.source_row_id.notna()].head(1),p.loc[p.missing_reason.isin(['SOURCE_ROW_STALE','INVALID_VENDOR_MARKETCAP'])].groupby('missing_reason').head(1)]).drop_duplicates('source_row_id')
 source=pq.ParquetFile(pf['source']['path']);offset=np.r_[0,np.cumsum([source.metadata.row_group(i).num_rows for i in range(source.num_row_groups)])];cache={};sample=[];master=pd.read_csv(e['datasets']['security_master'],keep_default_na=False)
 for row in witnesses.itertuples():
  ordinal=int(row.source_row_id);g=int(np.searchsorted(offset,ordinal,side='right')-1)
  if g not in cache:cache[g]=source.read_row_group(g,columns=policy['source_projection']).to_pandas()
  raw=cache[g].iloc[ordinal-offset[g]]
  check('raw_date_'+str(ordinal),raw.date==row.source_date_raw);check('raw_ticker_'+str(ordinal),raw.ticker==row.source_ticker);check('raw_cap_'+str(ordinal),raw.marketcap==row.source_marketcap_millions);check('raw_lastupdated_'+str(ordinal),str(raw.lastupdated)==str(row.source_lastupdated_raw) or (str(raw.lastupdated)=='' and pd.isna(row.source_lastupdated_raw)))
  native=master.loc[master.ticker.eq(raw.ticker),'permaticker'];check('raw_native_'+str(ordinal),len(native)==1 and int(native.iloc[0])==row.permaticker)
  if pd.notna(row.vendor_reported_marketcap_snapshot_USD):check('raw_decimal_unit_'+str(ordinal),abs(Decimal(str(raw.marketcap))*Decimal('1000000')-Decimal(str(row.vendor_reported_marketcap_snapshot_USD)))<Decimal('0.00001'))
  sample.append({'permaticker':row.permaticker,'score_month':row.score_month,'score_at':str(row.score_at),'source_row_id':ordinal,'source_date':raw.date,'available_at':str(row.source_available_at),'source_millions':raw.marketcap,'USD':None if pd.isna(row.vendor_reported_marketcap_snapshot_USD) else row.vendor_reported_marketcap_snapshot_USD,'missing_reason':row.missing_reason,'selection_origin':row.selection_origin,'source_row_group':g})
 put('actual_source_witnesses.json',{'status':'PASS','samples':sample,'row_groups_read_for_QA':len(cache),'not_a_second_full_scan':True})
 # Explicit artificial boundary fixtures,not vendor observations andnot indicators.
 scoreclock=keys.score_at.iloc[0];pos=np.searchsorted(cal.close_at.dt.as_unit('ns').astype('int64'),scoreclock.value,side='right')-1
 fixturekeys=pd.DataFrame({'security_id':['ARTIFICIAL:'+str(i) for i in range(4)],'score_month':[201001]*4,'score_at':[scoreclock]*4})
 dates=[cal.session_date.iloc[pos-10].strftime('%Y-%m-%d'),cal.session_date.iloc[pos-11].strftime('%Y-%m-%d'),cal.session_date.iloc[pos-1].strftime('%Y-%m-%d'),None]
 chosen=pd.DataFrame({'source_row_id':pd.array([1,2,3,None],dtype='Int64'),'source_date_raw':dates,'source_lastupdated_raw':dates,'source_marketcap_millions':['5','5','0',None],'source_ticker':['ARTIFICIAL']*4})
 f=render(fixturekeys,chosen,cal,policy);check('fixture_age10_inclusive_age11_null',f.vendor_reported_marketcap_snapshot_USD.iloc[0]==5000000 and pd.isna(f.vendor_reported_marketcap_snapshot_USD.iloc[1]));check('fixture_latest_invalid_not_old_good',pd.isna(f.vendor_reported_marketcap_snapshot_USD.iloc[2]) and f.missing_reason.iloc[2]=='INVALID_VENDOR_MARKETCAP');check('fixture_missing_not_zero',pd.isna(f.vendor_reported_marketcap_snapshot_USD.iloc[3]))
 # Native key and clock guards,before publishing.
 try:read_delayed_size(201001)
 except RuntimeError:check('consumer_incomplete_rejected',True)
 else:raise AssertionError('incomplete consumed')
 check('all327_parts_andreceipts_roundtrip',all(sha(OUT/'delta_parts'/f'rg_{g:04d}.parquet')==read(OUT/'row_group_receipts'/f'rg_{g:04d}.json')['part_sha256'] for g in range(327)))
 check('frozen_inputs_unchanged',all(sha(path)==x['sha256'] and Path(path).stat().st_mtime_ns==x['mtime_ns'] for path,x in pf['frozen_inputs'].items()))
 check('oldB5_manifest_files_unchanged',all(sha(path)==x['sha256'] for path,x in read(OUT.parent/'manifest.json')['files'].items()))
 summary={'status':'PASS_VENDOR_SNAPSHOT_DELAYED_CLOCK_ONLY','check_count':len(checks),'checks':checks,'keys':len(p),'usable':int(usable.sum()),'missing_counts':p.missing_reason.value_counts().to_dict(),'late_lastupdated_rows':int(late.sum()),'new_source_selected':int(p.source_selection_changed_vs_canonical_checkpoint.sum()),'shared_key_source_changes':int(changed.sum()),'population_difference':keydiff,'independent_method':'backward merge_asof over old interval source candidates plus incremental source rows,not builder matrixcarry','limits':'source-wide extraction correctness inherited old QA+327newreceipts+exactsource witnesses;strictvintage/exactME/historicalindustry notcertified','artificial_boundaries_separate':True,'no_factor_or_effects':True}
 put('validation.json',summary);state.update(status='COMPLETE',data_complete=True,validation_sha256=sha(OUT/'validation.json'),validation_code_sha256=sha(Path(__file__)),reader_sha256=sha(OUT/'reader.py'),completed_at=pd.Timestamp.now(tz='UTC').isoformat());put('run_manifest.json',state)
 # Actual consumption after complete,and key/clock gates.
 actual=read_delayed_size('201001',permaticker='199059',as_of='2010-02-01T21:00:01Z');assert len(actual)==1 and actual.source_date_raw.iloc[0]=='2010-01-29'
 rejected=[]
 for label,args in [('fraction_id',{'permaticker':199059.5}),('bool_id',{'permaticker':True}),('canonical_clock',{'as_of':'2010-01-29T21:00:01Z'}),('naive_clock',{'as_of':'2010-02-01'})]:
  try:read_delayed_size(201001,**args)
  except ValueError:rejected.append(label)
  else:raise AssertionError(label)
 put('consumer_checks.json',{'status':'PASS','actual_AAPL_source_date':'2010-01-29','actual_available_at':str(actual.source_available_at.iloc[0]),'rejected':rejected,'incomplete_rejected_before_publish':True})
 event('independent all-key validation andconsumer','PASS_VENDOR_SNAPSHOT_ONLY','validation.json;consumer_checks.json');print(json.dumps({'status':summary['status'],'checks':len(checks),'rows':len(p),'usable':int(usable.sum()),'new_sources':summary['new_source_selected'],'shared_changes':int(changed.sum())}),flush=True)
if __name__=='__main__':main()

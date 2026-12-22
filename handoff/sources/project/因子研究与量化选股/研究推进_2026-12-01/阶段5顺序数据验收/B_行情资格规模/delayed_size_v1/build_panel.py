"""Combine frozen canonical checkpoint baseline with newly-available eligible source rows."""
import sys,os,traceback
from pathlib import Path
import numpy as np,pandas as pd,pyarrow.parquet as pq
from preflight import OUT,OLD,inputs,read,put,sha,event

def render(keys,chosen,cal,policy):
 """Quality is applied after latest-source selection;no fallback or zero fill."""
 assert len(keys)==len(chosen) and not keys.duplicated(['security_id','score_month']).any()
 p=keys.reset_index(drop=True).copy();chosen=chosen.reset_index(drop=True)
 for col in chosen.columns:
  if col!='key_index':p[col]=chosen[col]
 p['source_date']=pd.to_datetime(p.source_date_raw,errors='coerce');p['source_lastupdated']=pd.to_datetime(p.source_lastupdated_raw,errors='coerce')
 p['source_available_at']=p.source_date.map(cal.set_index('session_date').close_at.shift(-1))
 has=p.source_row_id.notna();number=pd.to_numeric(p.source_marketcap_millions,errors='coerce').to_numpy(dtype='float64');positive=has.to_numpy()&np.isfinite(number)&(number>0)
 days=cal.session_date.to_numpy(dtype='datetime64[D]');closes=cal.close_at.dt.as_unit('ns').astype('int64').to_numpy();scorepos=np.searchsorted(closes,p.score_at.dt.as_unit('ns').astype('int64'),side='right')-1
 sourcepos=np.searchsorted(days,p.source_date.to_numpy(dtype='datetime64[D]'))
 ages=scorepos-sourcepos;within=has.to_numpy()&(ages<=policy['maximum_age_sessions'])&(ages>=0);valid=positive&within
 p['source_age_sessions']=pd.array(np.where(has,ages,-1),dtype='Int64');p.loc[~has,'source_age_sessions']=pd.NA
 p['source_marketcap_valid']=positive;p['within_stale_budget']=within;p['vendor_reported_marketcap_snapshot_USD']=np.where(valid,number*policy['conversion_factor'],np.nan)
 p['missing_reason']=np.select([~has.to_numpy(),has.to_numpy()&~within,within&~positive],['NO_AVAILABLE_SOURCE_ROW','SOURCE_ROW_STALE','INVALID_VENDOR_MARKETCAP'],default='')
 p['late_lastupdated_warning']=has&p.source_lastupdated.gt(p.score_at.dt.tz_localize(None).dt.normalize());p['lastupdated_missing_warning']=has&p.source_lastupdated.isna()
 p['source_unit']='USD millions';p['output_unit']='USD';p['snapshot_id']=policy['snapshot_id'];p['me_scope']='VENDOR_REPORTED_SNAPSHOT_NOT_CERTIFIED_CLASS_OR_FIRM_ME';p['strict_PIT_vintage_verified']=False;p['historical_industry']=None;p['industry_missing_reason']='UNKNOWN_HISTORICAL_INDUSTRY'
 assert p.loc[has,'source_available_at'].le(p.loc[has,'score_at']).all();assert p.loc[valid,'source_age_sessions'].between(1,10).all()
 return p

def main():
 state=read(OUT/'run_manifest.json');assert state['source_scan_complete'] and not state['data_complete']
 state.update(status='INCOMPLETE_BUILDING_PANEL',postprocess_pid=os.getpid());put('run_manifest.json',state)
 try:
  e,keys,cal=inputs();policy=read(OUT/'policy.json');cp=pd.read_parquet(OLD/'latest_interval_checkpoint.parquet');oldkeys=pd.read_parquet(OLD/'target_keys.parquet');oldids=np.sort(oldkeys.permaticker.unique());months=np.sort(oldkeys.score_month.unique());M=len(months)
  matrix=np.full((len(oldids),M),-1,dtype='int64');matrix.flat[cp.cell_index.to_numpy()]=np.arange(len(cp));carry=np.maximum.accumulate(matrix,axis=1)
  cells=carry[np.searchsorted(oldids,keys.permaticker),np.searchsorted(months,keys.score_month)];has=cells>=0;baseline=cp.iloc[np.maximum(cells,0)].reset_index(drop=True)
  master=pd.read_csv(e['datasets']['security_master'],keep_default_na=False);tickers=master.set_index('permaticker').ticker
  baseline=pd.DataFrame({'key_index':np.arange(len(keys)),'source_ticker':keys.permaticker.map(tickers),'source_date_raw':pd.to_datetime(baseline.source_day,unit='D').dt.strftime('%Y-%m-%d'),'source_lastupdated_raw':pd.to_datetime(baseline.lastupdated_day.where(baseline.lastupdated_day>=0),unit='D').dt.strftime('%Y-%m-%d'),'source_marketcap_millions':baseline.marketcap_source_millions,'source_row_id':pd.array(baseline.source_row_id,dtype='Int64'),'selection_origin':'REUSED_CANONICAL_CHECKPOINT'})
  fields=['source_ticker','source_date_raw','source_lastupdated_raw','source_marketcap_millions','source_row_id'];baseline.loc[~has,fields]=None;baseline.loc[~has,'selection_origin']='NO_SOURCE'
  delta=pq.read_table(sorted((OUT/'delta_parts').glob('*.parquet'))).to_pandas();assert not delta.duplicated(['score_month','permaticker']).any()
  delta=keys[['score_month','permaticker']].reset_index(names='key_index').merge(delta,on=['score_month','permaticker'],how='inner',validate='one_to_one');delta['selection_origin']='NEWLY_AVAILABLE_DATE'
  candidates=pd.concat([baseline,delta[['key_index']+fields+['selection_origin']]],ignore_index=True);candidates['date_sort']=pd.to_datetime(candidates.source_date_raw,errors='coerce')
  assert not candidates.loc[candidates.source_row_id.notna()].duplicated(['key_index','date_sort']).any()
  selected=candidates.sort_values(['key_index','date_sort'],na_position='first').drop_duplicates('key_index',keep='last').sort_values('key_index').drop(columns='date_sort').reset_index(drop=True)
  assert len(selected)==len(keys) and np.array_equal(selected.key_index,np.arange(len(keys)))
  panel=render(keys,selected,cal,policy);panel['canonical_baseline_source_row_id']=pd.array(baseline.source_row_id,dtype='Int64')
  panel['source_selection_changed_vs_canonical_checkpoint']=panel.source_row_id.fillna(-1).ne(panel.canonical_baseline_source_row_id.fillna(-1))
  panel['canonical_score_at']=keys.score_month.map(oldkeys.groupby('score_month').score_at.first())
  panel.to_parquet(OUT/'vendor_size_delayed_panel.parquet',index=False,compression='zstd',row_group_size=32768);saved=pd.read_parquet(OUT/'vendor_size_delayed_panel.parquet');pd.testing.assert_frame_equal(panel,saved,check_exact=True,check_dtype=False)
  monthly=panel.groupby('score_month').agg(keys=('permaticker','size'),new_source_selected=('source_selection_changed_vs_canonical_checkpoint','sum'),usable=('vendor_reported_marketcap_snapshot_USD','count'),late_lastupdated=('late_lastupdated_warning','sum'));monthly.to_csv(OUT/'monthly_selection_changes.csv')
  state.update(status='INCOMPLETE_PENDING_VALIDATION',data_complete=False,panel_rows=len(panel),numeric_rows=int(panel.vendor_reported_marketcap_snapshot_USD.notna().sum()),missing_counts=panel.missing_reason.value_counts().to_dict(),new_source_selected=int(panel.source_selection_changed_vs_canonical_checkpoint.sum()),panel_path=str(OUT/'vendor_size_delayed_panel.parquet'),panel_sha256=sha(OUT/'vendor_size_delayed_panel.parquet'),panel_bytes=(OUT/'vendor_size_delayed_panel.parquet').stat().st_size,build_code_sha256={str(OUT/n):sha(OUT/n) for n in ['preflight.py','extract_delta.py','build_panel.py']});put('run_manifest.json',state)
  event('combine checkpoint andincrement','PASS_PENDING_VALIDATION','monthly_selection_changes.csv;vendor_size_delayed_panel.parquet');print({k:state[k] for k in ['status','panel_rows','numeric_rows','missing_counts','new_source_selected']})
 except BaseException:
  state.update(status='INCOMPLETE_POSTPROCESS_FAILED',data_complete=False,error=traceback.format_exc());put('run_manifest.json',state);raise
if __name__=='__main__':main()

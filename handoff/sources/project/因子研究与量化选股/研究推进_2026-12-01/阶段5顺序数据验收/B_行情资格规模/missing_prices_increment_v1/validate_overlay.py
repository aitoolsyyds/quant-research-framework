"""All small-overlay rows andclock/source/native boundaries;no factor values or market scans."""
import tempfile,json,os,subprocess,shlex,datetime
from pathlib import Path
import numpy as np,pandas as pd,pyarrow.parquet as pq
from build_overlay import OUT,B,STORE,ENTRY,read,sha,put,load
from reader import read_history,ordinary_prices_asof,combine_history
checks={}
def check(name,value):assert bool(value),name;checks[name]='PASS'

def main():
 state=read(OUT/'run_manifest.json');assert not state['data_complete'];e=read(ENTRY);mapping=read(OUT/'mapping_contract.json')['mappings'];p=pd.read_parquet(OUT/'ordinary_price_overlay.parquet');u=pd.read_parquet(OUT/'unresolved_preseparation.parquet');q=pd.read_parquet(STORE/'quarantine.parquet')
 check('1289_exact_partition',len(p)==1234 and len(u)==55 and set(p.source_row_id).isdisjoint(u.source_row_id) and set(p.source_row_id)|set(u.source_row_id)==set(q.source_row_id))
 qindex=q.set_index('source_row_id');fields=['ticker','date','open','high','low','close','volume','closeadj','closeunadj','lastupdated','field_issue_mask','zero_volume','bar_close_at','available_at']
 for col in fields:check('all_overlay_preserves_'+col,p[col].reset_index(drop=True).equals(qindex.loc[p.source_row_id,col].reset_index(drop=True)))
 for col in fields:check('all_unresolved_preserves_'+col,u[col].reset_index(drop=True).equals(qindex.loc[u.source_row_id,col].reset_index(drop=True)))
 check('preseparation_not_assigned_common',u.permaticker.isna().all() and pd.to_datetime(u.date).lt(u.ordinary_start).all());check('postseparation_only',pd.to_datetime(p.date).ge(p.ordinary_start).all())
 check('native_ID_security_id_binding',p.security_id.eq('SHARADAR:'+p.permaticker.astype(str)).all());check('no_duplicate_dates_or_ordinals',not p.duplicated(['permaticker','date']).any() and p.source_row_id.is_unique)
 cal=pd.read_csv(e['calendar']['path']);cal.session_date=pd.to_datetime(cal.session_date);cal['close_at']=pd.to_datetime(cal['close'],utc=True).dt.as_unit('ns');cmap=cal.set_index('session_date').close_at
 check('all_actual_session_closes',all(a==b for a,b in zip(pd.to_datetime(p.date).map(cmap),p.bar_close_at)));check('all_next_session_availability',all(a==b for a,b in zip(pd.to_datetime(p.date).map(cmap.shift(-1)),p.available_at)));check('all_utc_after_observation',p.available_at.gt(p.bar_close_at).all() and p.available_at.dt.year.ge(2024).all());check('unchanged_field_quality',p.field_issue_mask.eq(0).all())
 spans=[]
 for row in mapping:
  d=p.loc[p.permaticker.eq(row['permaticker'])];expected=cal.loc[cal.session_date.between(pd.Timestamp(row['ordinary_observation_start']),pd.to_datetime(d.date).max())]
  check('complete_postsep_sessions_'+str(row['permaticker']),set(pd.to_datetime(d.date))==set(expected.session_date));spans.append({'permaticker':row['permaticker'],'ordinary_start':row['ordinary_observation_start'],'rows':len(d),'expected_sessions':len(expected),'zero_volume':int(d.zero_volume.sum())})
 # Exact source ordinals forfour actualrows,onlytheir rowgroups andeleven fields.
 source=Path(read(STORE/'manifest.json')['source']['path']);raw=pq.ParquetFile(source);offset=np.r_[0,np.cumsum([raw.metadata.row_group(i).num_rows for i in range(raw.num_row_groups)])]
 witness=pd.concat([d.iloc[[0,-1]] for _,d in p.groupby('permaticker')]);cache={};samples=[]
 for row in witness.itertuples():
  ordinal=int(row.source_row_id);g=int(np.searchsorted(offset,ordinal,side='right')-1)
  if g not in cache:cache[g]=raw.read_row_group(g,columns=['ticker','date','open','high','low','close','volume','closeadj','closeunadj','lastupdated']).to_pandas()
  actual=cache[g].iloc[ordinal-offset[g]];check('raw_ticker_'+str(ordinal),actual.ticker==row.ticker);check('raw_date_'+str(ordinal),pd.Timestamp(actual.date).date()==row.date)
  for col in ['open','high','low','close','volume','closeadj','closeunadj']:check('raw_value_'+str(ordinal)+'_'+col,float(actual[col])==float(getattr(row,col)))
  samples.append({'permaticker':row.permaticker,'source_ticker':row.ticker,'date':str(row.date),'source_row_id':ordinal,'raw_row_group':g,'close':row.close,'available_at':str(row.available_at)})
 put('source_witnesses.json',{'status':'PASS','samples':samples,'only_exact_groups_read':len(cache),'full_stocks_or_daily_scans':0})
 # Fixtures use isolated complete manifests;the realoverlay remainsunpublished untilallpass.
 with tempfile.TemporaryDirectory(dir=OUT,prefix='reader_fixture_') as name:
  root=Path(name)
  for file in ['mapping_contract.json','input_bindings.json','ordinary_price_overlay.parquet']:(root/file).symlink_to(OUT/file)
  (root/'validation.json').write_text(json.dumps({'fixture_only':True,'not_actual_numeric_validation':True}))
  (root/'run_manifest.json').write_text(json.dumps(dict(state,status='COMPLETE',data_complete=True,validation_sha256=sha(root/'validation.json'))))
  for row in mapping:
   pid=row['permaticker'];d=read_history(str(pid),root=root);check('consumer_full_history_'+str(pid),len(d)==len(p.loc[p.permaticker.eq(pid)]));check('consumer_no_presep_'+str(pid),pd.to_datetime(d.date).min()==pd.Timestamp(row['ordinary_observation_start']))
   first=d.iloc[0];before=ordinary_prices_asof(pid,first.available_at-pd.Timedelta(seconds=1),root=root);at=ordinary_prices_asof(pid,first.available_at,root=root)
   check('consumer_before_clock_'+str(pid),before.empty);check('consumer_exact_clock_'+str(pid),len(at)==1 and at.purpose_field_quality_ready.all());check('consumer_future_not_backfilled_'+str(pid),at.available_at.le(first.available_at).all())
  original=load('overlay_validation_old',B/'full_daily_v1/daily_store.py').read_security(STORE,199059,start='2020-01-01',end='2020-01-31',signal_at='2020-02-01T00:00:00Z');untouched=read_history(199059,start='2020-01-01',end='2020-01-31',signal_at='2020-02-01T00:00:00Z',root=root)
  check('unaffected_real_AAPL_values',all(original[col].equals(untouched[col]) for col in original.columns))
  zero=p.loc[p.zero_volume].iloc[0];z=ordinary_prices_asof(int(zero.permaticker),zero.available_at,start=str(zero.date),end=str(zero.date),root=root);check('zero_volume_observation_retained',len(z)==1 and z.zero_volume.all() and not z.execution_ready.any())
  for label,args in [('fraction',{'permaticker':641563.5,'as_of':'2025-01-01T00:00:00Z'}),('bool',{'permaticker':True,'as_of':'2025-01-01T00:00:00Z'}),('unicode',{'permaticker':'６４１５６３','as_of':'2025-01-01T00:00:00Z'}),('naive',{'permaticker':641563,'as_of':'2025-01-01'}),('NaT',{'permaticker':641563,'as_of':pd.NaT})]:
   try:ordinary_prices_asof(root=root,**args)
   except ValueError:check('consumer_reject_'+label,True)
   else:raise AssertionError(label)
  (root/'run_manifest.json').write_text(json.dumps(dict(state,status='INCOMPLETE_PENDING_VALIDATION',data_complete=False)))
  try:read_history(641563,root=root)
  except RuntimeError:check('consumer_incomplete_rejected',True)
  else:raise AssertionError('incomplete')
 # Artificial duplicates/conflicts mustraise,not silentlydedupeoroverwritestore.
 d=p.loc[p.permaticker.eq(641563)].head(1).copy()
 for label,extra in [('duplicate',d.copy()),('conflict',d.assign(close=d.close+1)),('mixed_date_type',d.assign(date=pd.to_datetime(d.date))),('ordinal_other_date',d.assign(date=pd.to_datetime(d.date)+pd.Timedelta(days=1))),('wrong_class',d.assign(permaticker=641785))]:
  try:combine_history(d,extra,641563)
  except ValueError:check('merge_reject_'+label,True)
  else:raise AssertionError(label)
 affected=pd.read_parquet(OUT/'affected38_keys_before_after.parquet');check('all38key_history_restored',len(affected)==38 and affected.after_available_ordinary_rows.gt(0).all() and affected.exact_monthend_source_observation.all());check('warmup_shortages_retained',affected.has15available_sessions.sum()==36)
 check('frozen_bound_inputs_unchanged',all(sha(path)==v['sha256'] and Path(path).stat().st_mtime_ns==v['mtime_ns'] for path,v in read(OUT/'input_bindings.json')['files'].items()))
 for file in [OUT.parent/'manifest.json',OUT.parent/'delayed_size_v1/manifest.json']:check('frozen_artifacts_'+file.parent.name,all(sha(path)==v['sha256'] for path,v in read(file)['files'].items()))
 put('validation.json',{'status':'PASS_ORDINARY_POST_SEPARATION_OVERLAY','checks':checks,'check_count':len(checks),'spans':spans,'restored_qualified_keys':38,'still_short_generic15session_history_keys':2,'preseparation_unresolved_rows':55,'source_full_scans':0,'new_factors_or_effects':False,'no_qualification_keys_removed':True})
 state.update(status='COMPLETE',data_complete=True,validation_sha256=sha(OUT/'validation.json'),reader_sha256=sha(OUT/'reader.py'),validation_code_sha256=sha(Path(__file__)),completed_at=pd.Timestamp.now(tz='Australia/Melbourne').isoformat());put('run_manifest.json',state)
 final=read_history(641563);check('actual_published_reader',len(final)==639)
 print(json.dumps({'status':'PASS_ORDINARY_POST_SEPARATION_OVERLAY','checks':len(checks)-1,'overlay':1234,'unresolved':55,'restored_keys':38},ensure_ascii=False))
if __name__=='__main__':main()

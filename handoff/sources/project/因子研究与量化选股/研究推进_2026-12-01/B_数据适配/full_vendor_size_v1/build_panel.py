"""One projected daily source scan;bounded dense interval state;exact canonical-key panel."""
import hashlib,json,os,time,traceback
from pathlib import Path
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from panel_core import latest_in_batch,carried_cells
from preflight import OUT,SOURCE,MASTER,put,sha


def finalize_panel(keys,target_ids,months,score_sessions,days,best_day,best_ord,best_update,best_available,best_number,best_raw,policy,master):
 M=len(months)
 key_native=np.searchsorted(target_ids,keys.permaticker.to_numpy());key_month=np.searchsorted(months,keys.score_month.to_numpy());cells,has=carried_cells(best_day,key_native,key_month,M)
 def datecolumn(array):
  result=np.full(len(keys),np.datetime64('NaT','ns'),dtype='datetime64[ns]');valid=has&(array[cells]>=0)
  result[valid]=array[cells[valid]].astype('datetime64[D]').astype('datetime64[ns]');return pd.Series(pd.to_datetime(result),index=keys.index)
 source_dates=datecolumn(best_day);lastupdates=datecolumn(best_update)
 avail=np.full(len(keys),np.iinfo('int64').min,dtype=np.int64);avail[has]=best_available[cells[has]]
 numbers=np.full(len(keys),np.nan);numbers[has]=best_number[cells[has]]
 obsidx=np.searchsorted(days,np.where(has,best_day[cells],0));ages=score_sessions[key_month]-obsidx
 within=has&(ages<=policy['maximum_age_sessions']);positive=np.isfinite(numbers)&(numbers>0);valid=within&positive
 values=np.where(valid,numbers*1_000_000,np.nan)
 reason=np.select([~has,has&~within,within&~positive],['NO_AVAILABLE_SOURCE_ROW','SOURCE_ROW_STALE','INVALID_VENDOR_MARKETCAP'],default='')
 panel=keys.copy();panel['vendor_reported_marketcap_snapshot_USD']=values;panel['source_marketcap_millions']=pd.array(np.where(has,best_raw[cells],None),dtype='string')
 panel['source_row_id']=pd.array(np.where(has,best_ord[cells],-1),dtype='Int64');panel.loc[~has,'source_row_id']=pd.NA
 panel['source_date']=source_dates;panel['source_available_at']=pd.to_datetime(avail,utc=True);panel['source_lastupdated']=lastupdates
 panel['source_age_sessions']=pd.array(np.where(has,ages,-1),dtype='Int64');panel.loc[~has,'source_age_sessions']=pd.NA
 panel['source_marketcap_valid']=has&positive;panel['within_stale_budget']=within;panel['missing_reason']=reason
 ticker_map=master.set_index('permaticker').ticker;panel['source_ticker']=keys.permaticker.map(ticker_map).where(has)
 panel['late_lastupdated_warning']=has&lastupdates.gt(panel.score_at.dt.tz_localize(None).dt.normalize())
 panel['lastupdated_missing_warning']=has&lastupdates.isna()
 panel['source_unit']='USD millions';panel['output_unit']='USD';panel['snapshot_id']=policy['snapshot_id'];panel['me_scope']='VENDOR_REPORTED_SNAPSHOT_NOT_CERTIFIED_CLASS_OR_FIRM_ME'
 panel['strict_PIT_vintage_verified']=False;panel['historical_industry']=None;panel['industry_missing_reason']='UNKNOWN_HISTORICAL_INDUSTRY'
 assert panel.loc[has,'source_available_at'].le(panel.loc[has,'score_at']).all()
 assert panel.loc[valid,'source_age_sessions'].between(1,10).all() and panel.loc[~valid,'missing_reason'].ne('').all()
 return panel

def write_panel(panel,path,expected_rows):
 panel.to_parquet(path,index=False,row_group_size=32768,compression='zstd')
 saved=pd.read_parquet(path)
 pd.testing.assert_frame_equal(panel,saved,check_dtype=False,check_exact=True)
 assert len(saved)==expected_rows and not saved.duplicated(['security_id','score_month']).any()
 return saved


def build():
 pf=json.loads((OUT/'preflight.json').read_text());policy=json.loads((OUT/'policy.json').read_text())
 assert sha(OUT/'policy.json')==pf['policy_sha256']
 fd=os.open(OUT/'build.lock',os.O_CREAT|os.O_EXCL|os.O_WRONLY);os.write(fd,str(os.getpid()).encode());os.close(fd)
 keys=pd.read_parquet(OUT/'target_keys.parquet');master=pd.read_csv(MASTER,keep_default_na=False,dtype={'permaticker':'int64'})
 cal=pd.read_csv(pf['calendar']).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
 days=cal.session_date.to_numpy(dtype='datetime64[D]').astype('int64');closes=cal.close_at.dt.as_unit('ns').astype('int64').to_numpy()
 target_ids=np.array(sorted(keys.permaticker.unique()),dtype=np.int64);months=np.array(sorted(keys.score_month.unique()),dtype=np.int64);M=len(months);N=len(target_ids)*M
 month_clocks=keys.groupby('score_month').score_at.first().reindex(months);score_ns=month_clocks.dt.as_unit('ns').astype('int64').to_numpy()
 score_sessions=np.searchsorted(closes,score_ns,side='right')-1
 day_lookup=pa.array(cal.session_date.dt.date.tolist(),type=pa.date32());symbols=pa.array(master.ticker.tolist());native=pa.array(master.permaticker,type=pa.int64())
 target_lookup=pa.array(target_ids,type=pa.int64())
 best_day=np.full(N,-1,dtype=np.int32);best_ord=np.full(N,-1,dtype=np.int64);best_update=np.full(N,-1,dtype=np.int32)
 best_available=np.full(N,np.iinfo('int64').min,dtype=np.int64);best_number=np.full(N,np.nan,dtype='float64');best_raw=np.empty(N,dtype=object);best_raw.fill(None)
 counters={k:0 for k in ['source_rows','known_master_rows','unmapped_ticker_rows','ever_target_rows','bad_target_date_rows','non_session_target_rows','after_last_score_rows','candidate_rows','invalid_marketcap_candidate_rows','interval_cell_updates']}
 (OUT/'batch_samples').mkdir();(OUT/'batch_receipts').mkdir();quarantine=None;start=time.time()
 source_stat=(SOURCE.stat().st_size,SOURCE.stat().st_mtime_ns);source=pq.ParquetFile(SOURCE)
 state={'version':'full-vendor-size-v1','status':'INCOMPLETE_SCANNING','data_complete':False,'source_scan_complete':False,'pid':os.getpid(),
  'started_at':pd.Timestamp.now(tz='UTC').isoformat(),'source':pf['source'],'policy_sha256':pf['policy_sha256'],'target_keys_sha256':pf['target_keys_sha256'],
  'input_preflight':str(OUT/'preflight.json'),'code_sha256':{str(p):sha(p) for p in [Path(__file__),OUT/'panel_core.py']},'counters':counters,
  'snapshot_id':policy['snapshot_id'],'canonical_rows':len(keys),'strict_PIT_vintage_verified':False}
 put(OUT/'run_manifest.json',state)
 try:
  for batchno,batch in enumerate(source.iter_batches(batch_size=122880,columns=policy['source_projection'],use_threads=False)):
   raw=pa.Table.from_batches([batch]);n=len(raw);ordinal=np.arange(counters['source_rows'],counters['source_rows']+n,dtype=np.int64)
   idx=pc.index_in(raw['ticker'],value_set=symbols);ids=pc.take(native,idx);known=pc.is_valid(ids).to_numpy();tpos=pc.index_in(ids,value_set=target_lookup)
   target=pc.is_valid(tpos).to_numpy();counters['source_rows']+=n;counters['known_master_rows']+=int(known.sum());counters['unmapped_ticker_rows']+=int((~known).sum());counters['ever_target_rows']+=int(target.sum())
   if (~known).any():
    q=raw.filter(pa.array(~known)).append_column('source_row_id',pa.array(ordinal[~known]));q=q.append_column('reason',pa.array(['UNMAPPED_NATIVE_TICKER']*len(q)))
    if quarantine is None:quarantine=pq.ParquetWriter(OUT/'unmapped_source_rows.parquet',q.schema,compression='zstd')
    quarantine.write_table(q)
   targetpos=np.flatnonzero(target);work=raw.take(pa.array(targetpos));work_ord=ordinal[targetpos]
   native_positions=pc.take(tpos,pa.array(targetpos)).to_numpy().astype('int64')
   date=pc.cast(pc.strptime(work['date'],format='%Y-%m-%d',unit='s',error_is_null=True),pa.date32())
   obsday=pc.fill_null(pc.cast(date,pa.int32()),-1).to_numpy().astype('int32');session_idx=pc.index_in(date,value_set=day_lookup)
   is_session=pc.is_valid(session_idx).to_numpy();validdate=obsday>=0
   counters['bad_target_date_rows']+=int((~validdate).sum());counters['non_session_target_rows']+=int((validdate&~is_session).sum())
   obsidx=pc.fill_null(session_idx,-1).to_numpy().astype('int64');availidx=obsidx+1
   available=closes[np.minimum(availidx,len(closes)-1)]
   slot=np.searchsorted(score_ns,available,side='left')
   usable_date=validdate&is_session&(availidx<len(closes));before_last=slot<M
   counters['after_last_score_rows']+=int((usable_date&~before_last).sum())
   candidate=usable_date&before_last;where=np.flatnonzero(candidate);counters['candidate_rows']+=len(where)
   rawcap=work['marketcap'];masked=pc.if_else(pc.is_in(rawcap,value_set=pa.array(['','N/A','NA','NaN','null'])),None,rawcap)
   try:numeric=pc.cast(masked,pa.float64()).to_numpy(zero_copy_only=False)
   except pa.ArrowInvalid:numeric=pd.to_numeric(rawcap.to_pandas(),errors='coerce').to_numpy(dtype='float64')
   counters['invalid_marketcap_candidate_rows']+=int((~np.isfinite(numeric[where])|(numeric[where]<=0)).sum())
   update=pc.cast(pc.strptime(work['lastupdated'],format='%Y-%m-%d',unit='s',error_is_null=True),pa.date32());updateday=pc.fill_null(pc.cast(update,pa.int32()),-1).to_numpy().astype('int32')
   flat=native_positions[where]*M+slot[where];pick=latest_in_batch(flat,obsday[where],work_ord[where]);chosen=where[pick];cells=flat[pick]
   if np.any(best_day[cells]==obsday[chosen]):raise ValueError('duplicate native source date across batches')
   newer=obsday[chosen]>best_day[cells];chosen=chosen[newer];cells=cells[newer]
   best_day[cells]=obsday[chosen];best_ord[cells]=work_ord[chosen];best_update[cells]=updateday[chosen];best_available[cells]=available[chosen];best_number[cells]=numeric[chosen]
   rawselected=np.array(pc.take(rawcap,pa.array(chosen)).to_pylist(),dtype=object);best_raw[cells]=rawselected
   assert np.array_equal(best_day[cells],obsday[chosen]) and np.array_equal(best_ord[cells],work_ord[chosen]) and np.allclose(best_number[cells],numeric[chosen],equal_nan=True)
   counters['interval_cell_updates']+=len(cells)
   # Every batch round-trips a bounded real update witness,not another full projected warehouse.
   probe=np.arange(min(16,len(chosen)));prows=chosen[probe];pcells=cells[probe]
   witness=pa.table({'source_row_id':best_ord[pcells],'permaticker':target_ids[pcells//M],'first_available_score_month':months[pcells%M],
     'source_date':pc.take(date,pa.array(prows)),'available_at':pa.array(best_available[pcells],type=pa.timestamp('ns','UTC')),
     'marketcap_source_millions':pa.array(best_raw[pcells].tolist(),type=pa.string())})
   path=OUT/'batch_samples'/f'batch_{batchno:04d}.parquet';pq.write_table(witness,path,compression='zstd');assert witness.equals(pq.read_table(path))
   receipt={'batch':batchno,'source_row_start':int(ordinal[0]),'source_rows':n,'candidate_rows':len(where),'state_updated_cells':len(cells),'sample_readback_rows':len(witness),
       'state_readback':'PASS','parquet_sample_readback':'PASS','sample_file':str(path),'sample_sha256':sha(path),'running_counters':counters.copy()}
   rpath=OUT/'batch_receipts'/f'batch_{batchno:04d}.json';put(rpath,receipt);assert json.loads(rpath.read_text())==receipt
   state.update(counters=counters.copy(),completed_batches=batchno+1,elapsed_seconds=round(time.time()-start,2));put(OUT/'run_manifest.json',state)
   if batchno%30==0:print(json.dumps({'pid':os.getpid(),'source_rows':counters['source_rows'],'elapsed':state['elapsed_seconds']}),flush=True)
  if quarantine:quarantine.close();quarantine=None
  assert counters['source_rows']==source.metadata.num_rows==pf['source']['rows']
  assert (SOURCE.stat().st_size,SOURCE.stat().st_mtime_ns)==source_stat
  filled=np.flatnonzero(best_day>=0)
  checkpoint=pa.table({'cell_index':filled,'source_day':best_day[filled],'source_row_id':best_ord[filled],
      'lastupdated_day':best_update[filled],'available_at':pa.array(best_available[filled],type=pa.timestamp('ns','UTC')),
      'marketcap_numeric':best_number[filled],'marketcap_source_millions':pa.array(best_raw[filled].tolist(),type=pa.string())})
  cp=OUT/'latest_interval_checkpoint.parquet';pq.write_table(checkpoint,cp,compression='zstd')
  assert pq.ParquetFile(cp).metadata.num_rows==len(filled)
  state.update(status='INCOMPLETE_BUILDING_PANEL',source_scan_complete=True,checkpoint_path=str(cp),checkpoint_sha256=sha(cp),
      checkpoint_rows=len(filled),source_scan_count=2,previous_scan_failed_after_source_read=True);put(OUT/'run_manifest.json',state)
  panel=finalize_panel(keys,target_ids,months,score_sessions,days,best_day,best_ord,best_update,best_available,best_number,best_raw,policy,master)
  path=OUT/'vendor_size_panel.parquet';saved=write_panel(panel,path,len(keys));valid=saved.vendor_reported_marketcap_snapshot_USD.notna().to_numpy()
  pd.DataFrame([{'stage':key,'rows':value} for key,value in counters.items()]).to_csv(OUT/'source_funnel.csv',index=False)
  saved.groupby(['score_month','missing_reason'],dropna=False).size().rename('rows').reset_index().to_csv(OUT/'monthly_funnel.csv',index=False)
  state.update(status='COMPLETE',data_complete=True,completed_at=pd.Timestamp.now(tz='UTC').isoformat(),output_path=str(path),output_bytes=path.stat().st_size,output_sha256=sha(path),
    panel_rows=len(saved),numeric_rows=int(valid.sum()),missing_counts=saved.missing_reason.value_counts().to_dict(),late_lastupdated_rows=int(panel.late_lastupdated_warning.sum()),
    source_scan_count=2,output_readback='PASS',policy_unchanged=sha(OUT/'policy.json')==pf['policy_sha256'],elapsed_seconds=round(time.time()-start,2))
  put(OUT/'run_manifest.json',state);print(json.dumps({'status':'COMPLETE','panel_rows':len(saved),'numeric_rows':int(valid.sum()),'source_rows':counters['source_rows'],'elapsed':state['elapsed_seconds']}),flush=True)
 except BaseException:
  if quarantine:quarantine.close()
  state.update(status='INCOMPLETE_FAILED',data_complete=False,error=traceback.format_exc(),counters=counters.copy());put(OUT/'run_manifest.json',state);raise
if __name__=='__main__':build()

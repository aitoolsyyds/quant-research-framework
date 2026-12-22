"""One resumable row-group projection retaining only newly-available actual target rows."""
import os,time,traceback,json
from pathlib import Path
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from preflight import OUT,OLD,read,sha,put,event,inputs
SCHEMA=pa.schema([('score_month',pa.int64()),('permaticker',pa.int64()),('source_ticker',pa.string()),('source_date_raw',pa.string()),('source_lastupdated_raw',pa.string()),('source_marketcap_millions',pa.string()),('source_row_id',pa.int64())])

def main():
 pf=read(OUT/'preflight.json');policy=read(OUT/'policy.json');e,keys,cal=inputs();assert sha(OUT/'policy.json')==pf['policy_sha256'] and sha(OUT/'target_keys.parquet')==pf['target_sha256']
 for p,v in pf['frozen_inputs'].items():assert sha(p)==v['sha256'] and Path(p).stat().st_mtime_ns==v['mtime_ns']
 source=Path(pf['source']['path']);assert (source.stat().st_size,source.stat().st_mtime_ns)==(pf['source']['bytes'],pf['source']['mtime_ns'])
 if read(OUT/'run_manifest.json')['data_complete']:raise RuntimeError('Complete output is frozen;do not rerun extraction')
 (OUT/'delta_parts').mkdir(exist_ok=True);(OUT/'row_group_receipts').mkdir(exist_ok=True)
 proof=read(OUT/'clock_delta_proof.json')['periods'];dates=[x['new_source_dates'][0] for x in proof];months=np.array([x['score_month'] for x in proof],dtype='int64');date_lookup=pa.array(dates)
 master=pd.read_csv(e['datasets']['security_master'],keep_default_na=False,dtype={'permaticker':'int64'});symbols=pa.array(master.ticker.tolist());native=pa.array(master.permaticker)
 target_codes=pa.array((keys.permaticker.to_numpy()*192+np.searchsorted(months,keys.score_month)).astype('int64'))
 binding=sha(OUT/'preflight.json')+':'+sha(Path(__file__));pfsource=pq.ParquetFile(source);start=time.time();rows=0;selected=0;readgroups=0;reused=0
 state={'version':policy['version'],'status':'INCOMPLETE_EXTRACTING','data_complete':False,'source_scan_complete':False,'pid':os.getpid(),'binding':binding,'source':pf['source'],'projected_columns':policy['source_projection'],'projected_compressed_bytes_estimate':pf['projected_compressed_bytes'],'source_passes_this_task':1,'scan_started_at':pd.Timestamp.now(tz='UTC').isoformat(),'completed_row_groups':0}
 put('run_manifest.json',state)
 try:
  for meta in pf['row_groups']:
   g=meta['row_group'];path=OUT/'delta_parts'/f'rg_{g:04d}.parquet';receipt=OUT/'row_group_receipts'/f'rg_{g:04d}.json'
   if receipt.exists():
    r=read(receipt);assert r['binding']==binding and sha(path)==r['part_sha256'] and pq.ParquetFile(path).metadata.num_rows==r['selected_rows'];reused+=1
   else:
    if path.exists():raise RuntimeError('Uncommitted part exists;inspect before recovery:'+str(path))
    raw=pfsource.read_row_group(g,columns=policy['source_projection'],use_threads=False) if meta['needed_by_date_stats'] else pa.Table.from_batches([],schema=pfsource.schema_arrow)
    pos=np.flatnonzero(pc.is_in(raw['date'],value_set=date_lookup).to_numpy(zero_copy_only=False));subset=raw.take(pa.array(pos));midx=pc.index_in(subset['date'],value_set=date_lookup).to_numpy(zero_copy_only=False).astype('int64')
    ids=pc.take(native,pc.index_in(subset['ticker'],value_set=symbols));native_np=pc.fill_null(ids,-1).to_numpy(zero_copy_only=False).astype('int64');valid=pc.is_in(pa.array(native_np*192+midx),value_set=target_codes).to_numpy(zero_copy_only=False);pick=np.flatnonzero(valid)
    ids_selected=native_np[pick];chosen= subset.take(pa.array(pick));take=lambda field:chosen[field]
    part=pa.Table.from_arrays([pa.array(months[midx[pick]]),pa.array(ids_selected),take('ticker'),take('date'),take('lastupdated'),take('marketcap'),pa.array(meta['start_ordinal']+pos[pick])],schema=SCHEMA)
    temporary=path.with_suffix('.tmp');pq.write_table(part,temporary,compression='zstd');assert part.equals(pq.read_table(temporary));temporary.replace(path)
    r={'row_group':g,'source_start_ordinal':meta['start_ordinal'],'source_rows':meta['rows'],'date_selected_rows':len(pos),'selected_rows':len(part),'binding':binding,'part_sha256':sha(path),'roundtrip':'PASS','estimated_projected_compressed_bytes':meta['projected_compressed_bytes'],'read_time_utc':pd.Timestamp.now(tz='UTC').isoformat()};put(str(receipt.relative_to(OUT)),r);readgroups+=1
   rows+=r['source_rows'];selected+=r['selected_rows'];state.update(completed_row_groups=g+1,source_rows_accounted=rows,selected_increment_rows=selected,groups_read_this_invocation=readgroups,groups_resumed=reused,elapsed_seconds=round(time.time()-start,3));put('run_manifest.json',state)
   if g%60==0:print(json.dumps({'pid':os.getpid(),'row_group':g,'source_rows':rows,'increment_rows':selected}),flush=True)
  assert rows==pfsource.metadata.num_rows==40067363 and (source.stat().st_size,source.stat().st_mtime_ns)==(pf['source']['bytes'],pf['source']['mtime_ns'])
  delta=pq.read_table(sorted((OUT/'delta_parts').glob('*.parquet'))).to_pandas();assert len(delta)==selected and not delta.duplicated(['permaticker','score_month']).any()
  state.update(status='INCOMPLETE_DELTA_READY',source_scan_complete=True,data_complete=False,delta_unique_keys=True,completed_at=pd.Timestamp.now(tz='UTC').isoformat());put('run_manifest.json',state)
  event('increment extraction','PASS_DELTA_ONLY_NOT_PANEL','run_manifest.json;row_group_receipts');print(json.dumps({'status':state['status'],'source_rows':rows,'delta_rows':selected,'groups_read':readgroups,'groups_resumed':reused}),flush=True)
 except BaseException:
  state.update(status='INCOMPLETE_FAILED',data_complete=False,error=traceback.format_exc());put('run_manifest.json',state);raise
if __name__=='__main__':main()

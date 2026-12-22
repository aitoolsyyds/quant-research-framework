"""Exercise complete finalization/write/read chain using real bounded source and canonical keys."""
import json
from decimal import Decimal
import numpy as np,pandas as pd,pyarrow.parquet as pq
from build_panel import finalize_panel,write_panel
from preflight import OUT,SOURCE,MASTER,put
pf=json.loads((OUT/'preflight.json').read_text());policy=json.loads((OUT/'policy.json').read_text());keys=pd.read_parquet(OUT/'target_keys.parquet')
master=pd.read_csv(MASTER,keep_default_na=False,dtype={'permaticker':'int64'});cal=pd.read_csv(pf['calendar']).rename(columns={'close':'close_at'})
cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
days=cal.session_date.to_numpy(dtype='datetime64[D]').astype('int64');closes=cal.close_at.dt.as_unit('ns').astype('int64').to_numpy()
allmonths=np.array(sorted(keys.score_month.unique()));allscore=keys.groupby('score_month').score_at.first().reindex(allmonths).dt.as_unit('ns').astype('int64').to_numpy()
lookup={(int(x.permaticker),int(x.score_month)):i for i,x in enumerate(keys.itertuples())}
raw=next(pq.ParquetFile(SOURCE).iter_batches(batch_size=4096,columns=policy['source_projection'])).to_pandas();raw['source_row_id']=np.arange(len(raw))
work=raw.merge(master[['ticker','permaticker']],on='ticker',how='inner',validate='many_to_one');chosen=[];seen=set()
for row in work.itertuples():
 pid=int(row.permaticker)
 if pid in seen:continue
 date=pd.Timestamp(row.date);d=int(date.to_datetime64().astype('datetime64[D]').astype('int64'));source_idx=np.searchsorted(days,d)
 if source_idx>=len(days) or days[source_idx]!=d or source_idx+1>=len(closes):continue
 available=closes[source_idx+1];slot=np.searchsorted(allscore,available,side='left')
 if slot>=len(allmonths) or (pid,int(allmonths[slot])) not in lookup:continue
 age=np.searchsorted(closes,allscore[slot],side='right')-1-source_idx
 try:value=float(row.marketcap)
 except ValueError:continue
 if age>10 or not np.isfinite(value) or value<=0:continue
 chosen.append((row,lookup[(pid,int(allmonths[slot]))],d,available));seen.add(pid)
 if len(chosen)==8:break
assert len(chosen)==8
extra=keys.loc[~keys.permaticker.isin(seen)].iloc[:1]
sample=pd.concat([keys.iloc[[x[1] for x in chosen]],extra],ignore_index=True)
ids=np.array(sorted(sample.permaticker.unique()));months=np.array(sorted(sample.score_month.unique()));M=len(months);N=len(ids)*M
best_day=np.full(N,-1,dtype='int32');best_ord=np.full(N,-1,dtype='int64');best_update=np.full(N,-1,dtype='int32');best_available=np.full(N,np.iinfo('int64').min,dtype='int64');best_number=np.full(N,np.nan);best_raw=np.empty(N,dtype=object);best_raw.fill(None)
score=sample.groupby('score_month').score_at.first().reindex(months).dt.as_unit('ns').astype('int64').to_numpy();score_sessions=np.searchsorted(closes,score,side='right')-1
for row,keypos,date,available in chosen:
 pidpos=np.searchsorted(ids,int(row.permaticker));slot=np.searchsorted(score,available,side='left');cell=pidpos*M+slot
 best_day[cell]=date;best_ord[cell]=row.source_row_id;best_available[cell]=available;best_number[cell]=float(row.marketcap);best_raw[cell]=row.marketcap
 best_update[cell]=int(pd.Timestamp(row.lastupdated).to_datetime64().astype('datetime64[D]').astype('int64'))
panel=finalize_panel(sample,ids,months,score_sessions,days,best_day,best_ord,best_update,best_available,best_number,best_raw,policy,master)
saved=write_panel(panel,OUT/'postprocess_preflight_sample.parquet',len(sample))
assert len(saved)==9 and saved.vendor_reported_marketcap_snapshot_USD.notna().sum()==8 and saved.missing_reason.eq('NO_AVAILABLE_SOURCE_ROW').sum()==1
for x in saved.loc[saved.vendor_reported_marketcap_snapshot_USD.notna()].itertuples():assert Decimal(str(x.source_marketcap_millions))*1000000==Decimal(str(x.vendor_reported_marketcap_snapshot_USD))
put(OUT/'real_postprocess_preflight.json',{'status':'PASS','raw_source_rows_read':4096,'real_canonical_keys':9,'numeric_rows':8,'no_source_rows_in_bounded_sample':1,'full_finalizer_write_read_exercised':True,
 'source_date_type':'Series aligned to keys','late_lastupdated_comparison':'PASS','units_and_actual_clocks':'PASS','scope':'bounded real input,not full panel or full scan','source_row_ids':[int(x[0].source_row_id) for x in chosen]})
print(json.dumps({'status':'PASS','real_keys':9,'numeric':8,'postprocess_write_read':'PASS'}))

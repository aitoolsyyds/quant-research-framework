"""Replay only the two diagnosed legacy aliases, without changing historical eligibility."""
from pathlib import Path
import pyarrow.parquet as pq
import 计划 as p
from daily_scope import check
from month_scope import calendar,publish
from roc_trial import commit
from gp_api_check import OUT as out
from t7_financial_reader import T7FinancialReader
from gp_sources import FIELDS,STORE
from gp_snapshot_impact import DEST,evaluate,month
from bisect import bisect_right
import pandas as pd,pyarrow as pa

if __name__=="__main__":
 p.verify_plan_files()
 p.require_external_output(DEST)
 with p.external_output_lock(DEST/'run.lock'):
  actions=out/'actions.zip'
  check(p.digest(actions)==p.load(out/'API全历史核对.json')['sha256']['actions.zip'],'actions')
  a=pd.read_csv(actions,dtype=str,keep_default_na=False)
  data=pd.read_parquet(DEST/'API财报行.parquet')
  data=data[data.ticker.isin(['VESI','EVRL'])]
  pairs=a[a.ticker.isin(data.ticker)&(a.action=='tickerchangefrom')&(a.date=='2026-11-23')]
  check(len(pairs)==2,'changes')
  mapping=dict(zip(pairs.contraticker,pairs.ticker))
  raw=T7FinancialReader().path
  check(p.digest(raw)==p.load(STORE/'输入.json')['files'][str(raw)],'source')
  chunks=[]
  offset=0
  for b in pq.ParquetFile(raw).iter_batches(columns=FIELDS,batch_size=131072):
   df=b.to_pandas()
   df['ordinal']=range(offset,offset+len(df))
   offset+=len(df)
   chunks.append(df[df.ticker.isin(mapping)&df.dimension.isin(['ARY','ARQ'])&(df.date<='2025-12-31')].copy())
  old=pd.concat(chunks).rename(columns={'ticker':'original'})
  old['ticker']=old.original.map(mapping)
  fields=['ticker','dimension','calendardate','date','reportperiod','fiscalperiod']
  joined=data.merge(old,on=fields,how='outer',validate='1:1',indicator=True,suffixes=('_api','_old'))
  check((joined._merge=='both').all() and len(joined)==20,'pairing')
  changed=joined[(joined.assets_api!=joined.assets_old)]
  check(len(changed)==1,'assets')
  for c in ['gp','revenue','cor']:check((joined[c+'_api']==joined[c+'_old']).all(),c)
  keys=pd.read_parquet(DEST/'月末影响.parquet')
  keys=keys[keys.security_id.isin(data.security_id)].reset_index(drop=True)
  sessions=calendar()
  days=list(sessions)
  anchors={month(d):sessions[n].isoformat() for d,n in zip(days,days[1:]) if d[:7]!=n[:7]}
  old['security_id']=old.ticker.map(data.set_index('ticker').security_id.to_dict())
  old['modeled_utc']=old.date.map(lambda d:sessions[days[bisect_right(days,d)]].isoformat())
  old['same_day_tie']=False
  old=old.sort_values(['security_id','dimension','reportperiod','date','ordinal'])
  alias=evaluate(old,keys,anchors)
  for col in ['exact','route','reason','reportperiod']:check(alias[col].equals(keys['new_'+col]),col)
  linked=keys.new_quarter_ordinals.map(lambda seq:int(changed.ordinal_api.iloc[0]) in seq)
  print(len(keys),alias.exact.notna().sum(),linked.sum(),(linked&alias.exact.notna()).sum())
  report=dict(actions=p.digest(actions),source=p.digest(raw),api=p.digest(DEST/'API财报行.parquet'),snapshot=p.digest(DEST/'月末影响.parquet'),
       rows=len(keys),same_result=len(keys),affected_window=int(linked.sum()),numeric_window=int((linked&alias.exact.notna()).sum()),strict_known_at_proven=False,
       changed_asset_rows=len(changed),new_values=int(alias.exact.notna().sum()),release='HELD_CLOCK')
  for name,frame in [('旧代码财报逐行对照',joined.drop(columns='_merge')),('旧代码月末复算',pd.concat([keys[['security_id','observation_date']],alias,linked.rename('changed_window')],axis=1))]:
   report[name]=publish(DEST/(name+'.parquet'),pa.Table.from_pandas(frame,preserve_index=False))
  commit(DEST/'旧代码复核.json',report)

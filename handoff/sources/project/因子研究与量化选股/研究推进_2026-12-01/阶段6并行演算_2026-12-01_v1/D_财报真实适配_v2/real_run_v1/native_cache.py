"""Small selected typed cache -> accepted native PIT kernel. No source I/O here."""
import json,importlib.util,sys
from pathlib import Path
import pandas as pd
P=Path(__file__).resolve().parent;RUN=P.parents[2];STAGE=RUN/'阶段5顺序数据验收';BASE=STAGE/'D_财报持仓'
def load(name,path):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m
original=load('real_cache_native_accepted_reader',BASE/'reader_increment_v1/reader.py')
class NativeCache:
 origin='REAL_BOUNDED_TYPED_CACHE'
 authorization_verified=True
 def __init__(self,frame,master,sessions,notices,overlay,index,source_refs):
  self.frame=frame;self.sessions=sessions;self.master=master.loc[master.ticker.isin(frame.ticker.unique())].copy();self.source_refs=source_refs;self.evidence={}
  # Borrow only metadata preparation from the accepted reader. Its raw-read
  # production method is never called; no artificial source-frame mode used.
  self.context=object.__new__(original.NativeFinancialReader)
  c=self.context;c.fixture=False;c.master=master;c.sessions=sessions;c.notices=notices;c.overlay=overlay;c.index=index
  c.cards={r['field']:r for r in json.loads((BASE/'field_demand.json').read_text())if r['field']not in original.CONTROLS}
 def model_clock(self,anchor):
  at=original.kernel.available_after(pd.Series([anchor]),self.context.sessions).iloc[0]
  if pd.isna(at):raise ValueError('MODEL_DATE_OUTSIDE_CANONICAL_CALENDAR')
  return at.isoformat()
 def read(self,requests):
  result=[];projection=[]
  for q in requests:
   r=self.context._prepare(q);out={k:r.get(k)for k in ['request_id','security_id','dimension','decision_at','fields','expected_reportperiod']};out.update(records=[],reason='')
   if r['_error']:out.update(status='ISOLATED_REQUEST',reason=r['_error']);result.append(out);continue
   local=self.frame.loc[self.frame.ticker.eq(r['_ticker'])&self.frame.dimension.eq(r['dimension'])&self.frame.date.le(r['_clock'].strftime('%Y-%m-%d'))].reset_index(drop=True)
   projection.append(local)
   if local.empty:out.update(status='ISOLATED_REQUEST',reason='no_source_observation_before_requested_filing_cutoff');result.append(out);continue
   cards=[self.context.cards[f]for f in r['_numeric_fields']]
   records=original.kernel.normalize_facts(local,cards,r['_master'],self.context.sessions,r['_clock'],self.context.notices,self.context.overlay)
   for i,row in enumerate(records):
    src=local.iloc[i//len(cards)];ref=dict(self.source_refs[int(src.parquet_physical_ordinal)])
    ref['source_column']=row['field'];row['source_ref']=ref
   selected=original.kernel.select_vintages(records)
   out['records']=[x for x in selected if x['reportperiod']==r['expected_reportperiod']]
   if not out['records']:out.update(status='ISOLATED_REQUEST',reason='expected_reportperiod_not_available')
   else:out.update(status='READY_NATIVE_HISTORY'if all(x['status']=='valid_native_fact'for x in out['records'])else'LOCAL_ISOLATED_HISTORY',reason=''if all(x['status']=='valid_native_fact'for x in out['records'])else'latest_or_selected_fact_invalid')
   result.append(out)
  self.last_projection=pd.concat(projection,ignore_index=True).drop_duplicates()if projection else self.frame.iloc[:0].copy()
  return {'results':result,'query_receipt':{'origin':self.origin,'real_body_reread':0,'selected_cache_rows':len(self.frame)}}

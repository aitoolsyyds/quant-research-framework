"""Memoize accepted raw-input normalizations once. No new financial cleaning rules."""
import importlib.util,sys,contextlib,collections
from pathlib import Path
from datetime import datetime
import pandas as pd
P=Path(__file__).resolve().parent;BASE=P.parent;V22=BASE/'D_收入研发共享输入_v22'
sys.path.insert(0,str(V22));import active_input,asof_input
FIELDS=('revenue','revenueusd','rnd')
@contextlib.contextmanager
def calendar_memo(sessions,dates):
 """One vectorized call to ORIGINAL available_after, exactresults cached, no replacementmodel."""
 kernel=asof_input.kernel;original=kernel.available_after;valid=[]
 for d in set(dates):
  try:
   if d is not None:valid.append(pd.Timestamp(d).date().isoformat())
  except (ValueError,TypeError):pass
 valid=sorted(set(valid));ats=original(pd.Series(valid),sessions);mapping=dict(zip(valid,ats));known=set(mapping)
 def memo(ds,ss,extra_sessions=0):
  if ss is not sessions or extra_sessions:raise ValueError('memo scope/calendar mismatch')
  keys=[pd.Timestamp(x).date().isoformat()for x in ds]
  if not set(keys)<=known:return original(ds,ss,extra_sessions)
  return pd.Series([mapping[k]for k in keys],index=ds.index,dtype='datetime64[ns, UTC]')
 kernel.available_after=memo
 try:yield
 finally:kernel.available_after=original
class PreparedIndex:
 def __init__(self,raw,quality,master,sessions,notices,cards,clock,progress=lambda *a:None):
  self.data={};self.special={};self.sessions=sessions;self.notices=notices;self.cards=cards;self.master=master;self.quality=quality;self.selection_calls=0
  self.empty=notices.iloc[:0].copy();self.noticeds={str(v)for v in notices.permaticker.astype(str)};self.normalized_rows=0
  all_dates=[r['date']for rows in raw.values()for r in rows]+notices.filing_date.astype(str).tolist()
  with calendar_memo(sessions,all_dates):
   for n,(sid,rows)in enumerate(raw.items(),1):
    frame=pd.DataFrame(rows,dtype=object);scoped=master.loc[master.security_id.eq(sid)].copy();assert len(scoped)==1
    out=active_input.available_history(frame,quality,scoped,sessions,pd.Timestamp(clock),self.empty,cards,list(FIELDS));self.normalized_rows+=len(frame)
    # Compact static record dictionaries; values/source refs are shared once, never percohort copies.
    source_clocks={r['parquet_physical_ordinal']:r.get('native_assumed_available_at')for r in rows}
    self.data[sid]=out['all_vintages']
    for r in self.data[sid]:r['source_filing_clock']=source_clocks.get(r['source_ref']['parquet_physical_ordinal'])or r['assumed_available_at']
    if sid.split(':')[1]in self.noticeds:self.special[sid]=frame
    if n%100==0:progress(n,self.normalized_rows)
  # Source rawframes onlyneeded forfew notice-scopedentities, discard general raw input copies.
 def select(self,sid,clock):
  self.selection_calls+=1
  if sid not in self.data:return []
  if sid in self.special:
   frame=self.special[sid];scoped=self.master.loc[self.master.security_id.eq(sid)].copy();notes=self.notices.loc[self.notices.permaticker.astype(str).eq(sid.split(':')[1])]
   dates=frame.date.tolist()+notes.filing_date.astype(str).tolist()
   with calendar_memo(self.sessions,dates):return active_input.available_history(frame,self.quality,scoped,self.sessions,pd.Timestamp(clock),notes,self.cards,list(FIELDS))['selected']
  candidates=[dict(r,decision_at=clock)for r in self.data[sid]if r.get('source_filing_clock')is None or pd.Timestamp(r['source_filing_clock'])<=pd.Timestamp(clock)]
  selected=asof_input.kernel.select_vintages(candidates)
  unresolved={r['reportperiod']for r in candidates if r['assumed_available_at']is None};keys={(r['reportperiod'],r['field'])for r in selected}
  for r in selected:
   if r['reportperiod']in unresolved:r.update(value=None,status='unresolved_source_timing_no_old_fallback')
  for r in candidates:
   if r['reportperiod']in unresolved and(r['reportperiod'],r['field'])not in keys:selected.append(dict(r,value=None,status='unresolved_source_timing_no_old_fallback'));keys.add((r['reportperiod'],r['field']))
  return selected

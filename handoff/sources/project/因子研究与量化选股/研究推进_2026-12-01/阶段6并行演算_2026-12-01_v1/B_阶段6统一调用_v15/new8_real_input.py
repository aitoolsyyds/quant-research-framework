"""Exact A25 existing narrow-cache loader. Original narrow part listing is reused; no original-source rescan.
Requires an adopted root authority passed by the real dispatcher BEFORE construction.
"""
from pathlib import Path
from collections import defaultdict
import json,hashlib,io,time,os,resource,bisect
from datetime import datetime
from unittest.mock import patch
from api import H
from new8_components import N,load,scoped_import_path
class Input:
 def __init__(self,authority,out):
  self.proposal=json.loads((H/'new8_exact_input_budget_proposal.json').read_text());self.authority=authority;self.out=Path(out);self.out.mkdir(parents=True,exist_ok=True);self.reads={};self.bytes=0;self.source_original_reads=0
  allowed=[p for g in self.proposal['groups'].values()for p in g['payloads']]+self.proposal['D24_auxiliary_exact_pins']+[self.proposal['D26_target_pool_auxiliary']];self.allowed={str(Path(p['path']).resolve()):(p['bytes'],p['sha256'])for p in allowed}
 def enforce_RSS(self,*args):
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
  if rss>self.authority['budgets']['RSS_bytes']:raise MemoryError('ROOT_NEW8_RSS_BUDGET')
 def bytes_once(self,pin):
  p=Path(pin['path']).resolve();key=str(p)
  if self.allowed.get(key)!=(pin['bytes'],pin['sha256']):raise ValueError('EXACT_NEW8_APPROVED_INPUT_WHITELIST')
  if key in self.reads:raise ValueError('NO_REOPEN_APPROVED_INPUT:'+key)
  if self.bytes+p.stat().st_size>self.authority['budgets']['total_payload_read_bytes']:raise ValueError('EXACT_NEW8_INPUT_READ_BUDGET')
  raw=p.read_bytes();self.bytes+=len(raw)
  record=dict(path=key,bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest(),mtime_ns=p.stat().st_mtime_ns,opens=1)
  self.enforce_RSS();self.reads[key]=record;(self.out/'input_reads.json').write_text(json.dumps(dict(status='INCOMPLETE_UNTIL_OUTPUT_COMMIT',files=self.reads,bytes=self.bytes),indent=2)+'\n')
  if len(raw)!=pin['bytes']or record['sha256']!=pin['sha256']:raise ValueError('EXACT_APPROVED_INPUT_PIN_CHANGED:'+key)
  return raw
 def parquet(self,pin,columns=None):
  import pyarrow as pa,pyarrow.parquet as pq
  table=pq.read_table(pa.BufferReader(self.bytes_once(pin)),columns=columns);self.reads[str(Path(pin['path']).resolve())].update(decoded_rows=table.num_rows,columns=table.column_names);return table
 def csv(self,pin,**kwargs):
  import pandas as pd
  frame=pd.read_csv(io.BytesIO(self.bytes_once(pin)),**kwargs);self.reads[str(Path(pin['path']).resolve())].update(decoded_rows=len(frame),columns=frame.columns.tolist(),format='CSV_GZIP'if str(pin['path']).endswith('.gz')else'CSV');return frame
 def ht(self):
  pin=self.proposal['groups']['HT_CLOSE_PACKET']['payloads'][0]
  return self.parquet(pin,columns=['native_security_id','session_date','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']).to_pylist()
 def monthly(self):
  rows=[]
  for pin in self.proposal['groups']['AGE_FAM_MONTHLY_SPOOL']['payloads']:rows.extend(self.parquet(pin).to_pylist())
  target=self.parquet(self.proposal['D26_target_pool_auxiliary']);column='permaticker'if'permaticker'in target.column_names else'native_security_id'
  if column not in target.column_names:
   if 'security_id'not in target.column_names:raise ValueError('EXACT_TARGET_NATIVE_KEY_COLUMN')
   targets=[int(x.split(':')[1])for x in target['security_id'].to_pylist()]
  else:targets=target[column].to_pylist()
  if len(targets)!=2590 or len(set(targets))!=2590 or any(type(x)is not int or x<=0 for x in targets):raise ValueError('COMPLETE_EXACT_D26_TARGET_POOL')
  return rows,targets
 @scoped_import_path
 def fiscal(self):
  import pandas as pd,pyarrow.parquet as pq
  folder=N/'D_收入研发真实计算runner_v24';import sys;sys.path.insert(0,str(folder));index_module=load('_B15_real_original_D24_index',folder/'prepared_index.py');op=load('_B15_real_original_D24_predictors',folder/'predictors.py');op.numerical_context();refs={str(Path(p['path']).resolve()):p for p in self.proposal['groups']['D24_COHORT_FACTS']['payloads']};original=pq.read_table
  def verified(path,*args,**kwargs):
   key=str(Path(path).resolve())
   if key not in refs:raise ValueError('ONLY_D24_ADOPTED_EXISTING_INPUT_PARTS')
   import pyarrow as pa
   table=original(pa.BufferReader(self.bytes_once(refs[key])),*args,**kwargs);self.reads[key].update(decoded_rows=table.num_rows,columns=table.column_names);return table
  raw=defaultdict(list);quality={};unresolved=[]
  with patch.object(pq,'read_table',verified):
   for packet in index_module.active_input.iter_input_parts():
    quality.update({r['parquet_physical_ordinal']:r for r in packet['quality'].to_pylist()})
    for r in packet['facts'].to_pylist():
     if r['identity_resolution']!='DIRECT_UNIQUE_NATIVE_TICKER':unresolved.append(dict(ordinal=r['parquet_physical_ordinal'],reason=r['identity_resolution']));continue
     raw[r['resolved_security_id']].append(r)
   V22=N/'D_收入研发共享输入_v22';qualification=pq.read_table(V22/'qualification_reference.parquet',columns=['score_month','security_id','eligible','eligibility_unknown','venue_has_paired_history_events','eligibility_reason','eligibility_asof_utc'])
  aux={Path(p['path']).name:p for p in self.proposal['D24_auxiliary_exact_pins']};master=self.csv(aux['security_master_native.csv'],dtype=str,keep_default_na=False,usecols=['ticker','security_id','currency']);sessions=self.csv(aux['XNAS_alias_schedule_1971_2026.csv.gz'],compression='gzip',usecols=['session_date','close']).rename(columns={'close':'close_at'});notices=self.csv(aux['financial_nonreliance_notices.csv'],dtype=str,keep_default_na=False)
  from new8_guards import require
  G=require('D24_SHARED_NATIVE_COHORT_INDEX',['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility'])['original_gate'];cards={x['source_field']:x for x in G['units']};index=index_module.PreparedIndex(raw,quality,master,sessions,notices,cards,'2021-01-04T21:00:00+00:00',progress=self.enforce_RSS);raw.clear();pools=defaultdict(set)
  for r in qualification.to_pylist():
   if r['eligible']:pools[str(r['score_month'])].add(r['security_id'])
  if len(pools['202012'])!=2590:raise ValueError('EXACT_D24_FULL_TARGET_KEYS')
  days=sessions.session_date.astype(str).tolist();closes=pd.to_datetime(sessions.close_at,utc=True).tolist()
  def date_clock(day):
   i=bisect.bisect_right(days,str(day));return closes[i].isoformat()if i<len(closes)else None
  def month_clock(m):return date_clock(op.date_end(m))
  return index,pools,month_clock,notices.to_dict('records'),date_clock,unresolved

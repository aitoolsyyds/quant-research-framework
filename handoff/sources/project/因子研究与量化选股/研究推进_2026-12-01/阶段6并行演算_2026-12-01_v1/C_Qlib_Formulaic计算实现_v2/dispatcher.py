"""Five exact daily adapters. Artificial route only until a separately pinned REAL release.
No storage/provider fallback, label, scoring or generic expression engine.
"""
from pathlib import Path
import json,hashlib,importlib.util,sys,math,re
from dataclasses import dataclass
import pandas as pd
from qlib.data.ops import Rank
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent

def checked(b):
 p=Path(b['path']);data=p.read_bytes()
 if len(data)!=b['bytes']or hashlib.sha256(data).hexdigest()!=b['sha256']:raise ValueError('BOUND_DEPENDENCY_CHANGED')
 return p

def load_helpers(policy):
 p=checked(policy['rsi_dispatcher_helpers']);s=importlib.util.spec_from_file_location('frozen_clock_helpers',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);return m

@dataclass(frozen=True)
class Request:
 source_id:str
 source_version:object
 project_version:str
 variant:str
 parameters:dict
 fields:tuple
 role:str='inReal'
 input_frequency:str='daily'
 score_frequency:str='daily'
 window_unit:str='input_session_slots'

@dataclass(frozen=True)
class ArtificialPacket:
 rows:tuple
 calendar:tuple
 closes:tuple
 availability:tuple
 security_ids:tuple
 snapshot:str
 model_id:str
 price_unit:str
 volume_unit:str
 origin:str='ARTIFICIAL'
 # Only needed for033; includes all eligible, not merely valid observations.
 pool_manifest:dict=None

class SeriesLeaf:
 def __init__(self,values):self.values=values
 def load(self,*args):return pd.Series(self.values,dtype=float)

class Calculator:
 def __init__(self):
  self.policy=json.loads((H/'policy.json').read_text());self.helpers=load_helpers(self.policy)
  for k in ['reader','registry','approval']:checked(self.policy['stage5'][k])
  checked(self.policy['native_ops']);self.reader=self.helpers.load_stage5_reader();self.decisions=[]
 def request(self,sid):
  b=self.policy['entries'][sid];return Request(sid,b['source_version'],b['project_version'],b['variant'],b['parameters'],tuple(b['fields']),role=b['role'])
 def _guard(self,r):
  c=self.policy['stage5'];bound=self.policy['entries'].get(r.source_id,{});roles=bound.get('role_bindings',{})
  for role in r.role.split('+'):
   fields=[roles[role]] if role in roles else list(r.fields)
   d=self.reader.read_for_use(r.source_id,role,purpose='stage6_numeric_validation',registry_sha256=c['registry']['sha256'],registry_version=c['registry_version'],binding={'fields':fields},stage5_approval={k:c['approval'][k]for k in ['path','sha256']})
   self.decisions.append({'source_id':r.source_id,'role':role,'fields':fields,'allowed':d.allowed,'code':d.code})
   if not d.allowed:raise ValueError('STAGE5_REJECT')
 def calculate(self,r,packet,*,chunk_rows=16):
  # Real Stage5 consumer guard is used even on artificial inputs. It opens no facts.
  self._guard(r)
  b=self.policy['entries'].get(r.source_id)
  if b is None:raise ValueError('NOT_BOUND')
  if r!=self.request(r.source_id):raise ValueError('EXACT_VERSION_ROLE_FIELDS_PARAMETERS_DAILY_REQUIRED')
  if type(packet)is not ArtificialPacket or packet.origin!='ARTIFICIAL':raise ValueError('ARTIFICIAL_ONLY')
  return self._calculate_bound(r,packet,chunk_rows)
 def _calculate_bound(self,r,p,chunk_rows):
  if type(chunk_rows)is not int or not 1<=chunk_rows<=84:raise ValueError('CHUNK_BOUND')
  if not 0<len(p.security_ids)<=12 or not 0<len(p.calendar)<=7 or len(p.rows)>84:raise ValueError('ARTIFICIAL_RESOURCE_BOUND')
  if p.price_unit!=self.policy['price_unit']or p.volume_unit!=self.policy['volume_unit']or not p.snapshot or not p.model_id:raise ValueError('UNIT_SNAPSHOT_MODEL')
  native=list(p.security_ids)
  if len(set(native))!=len(native)or any(type(i)is not str or re.fullmatch(r'SHARADAR:[1-9][0-9]*',i)is None or int(i.split(':')[1])>2**63-1 for i in native):raise ValueError('ASCII_NATIVE_CLASS')
  hh=self.helpers;days=[hh.day(d)for d in p.calendar];closes=[hh.aware(t)for t in p.closes];avail=[hh.aware(t)for t in p.availability]
  if len(days)!=len(closes)or len(days)!=len(avail)or days!=sorted(set(days)):raise ValueError('CALENDAR_SLOTS')
  if closes!=sorted(set(closes))or avail!=sorted(set(avail))or any(c.date()!=d or a<=c for d,c,a in zip(days,closes,avail))or any(avail[i]!=closes[i+1]for i in range(len(days)-1)):raise ValueError('CALENDAR_NEXT_SESSION_CLOCK')
  fields={f.split('.')[1] for f in r.fields};frame={}
  keys={'origin','security_id','session_date','snapshot','bar_close_at','assumed_available_at','values','valid'}
  for start in range(0,len(p.rows),chunk_rows):
   for row in p.rows[start:start+chunk_rows]:
    if set(row)!=keys or row['origin']!=p.origin:raise ValueError('POSITIVE_INPUT_FIELDS_OR_ORIGIN')
    k=(row['security_id'],row['session_date'])
    if k in frame or k[0]not in native or k[1]not in p.calendar:raise ValueError('DUPLICATE_WRONG_NATIVE_OR_DATE')
    i=p.calendar.index(k[1])
    if row['snapshot']!=p.snapshot or hh.aware(row['bar_close_at'])!=closes[i]or hh.aware(row['assumed_available_at'])!=avail[i]:raise ValueError('OBSERVATION_CLOCK_SNAPSHOT')
    if set(row['values'])!=fields or set(row['valid'])!=fields or any(type(v)is not bool for v in row['valid'].values()):raise ValueError('EXACT_ROLE_VALUE_VALIDITY_FIELDS')
    frame[k]=row
  if set(frame)!={(n,d)for n in native for d in p.calendar}:raise ValueError('FULL_GRID_KEYS_REQUIRED')
  if r.source_id=='FORMULAIC101:033':
   pm=p.pool_manifest
   if not isinstance(pm,dict)or set(pm)!={'origin','version','eligible_by_date','snapshot','model_id'}or pm['origin']!=p.origin or pm['snapshot']!=p.snapshot or pm['model_id']!=p.model_id or not pm['version']:raise ValueError('EXPLICIT_COMPLETE_POOL_MANIFEST')
   if set(pm['eligible_by_date'])!=set(p.calendar)or any(len(v)!=len(set(v))or set(v)!=set(native)for v in pm['eligible_by_date'].values()):raise ValueError('POOL_EXACT_ELIGIBLE_KEYS')
  def value(n,d,f):
   row=frame[n,d];v=row['values'][f]
   if not row['valid'][f]or type(v)not in (int,float)or not math.isfinite(v):return None
   if f!='volume'and v<=0:return None
   if f=='volume'and v<0:return None
   return float(v)
  results=[]
  for n in native:
   series=[value(n,d,'close')for d in p.calendar] if r.source_id=='QLIB::RANK'else None
   ranks=Rank(SeriesLeaf(series),5)._load_internal(n,0,len(days)-1).tolist()if series is not None else None
   for i,d in enumerate(p.calendar):
    values={f:value(n,d,f)for f in fields};reason=None;raw=None;deps=[i]
    if any(v is None for v in values.values()):reason='MISSING_OR_INVALID_REQUIRED_FIELD'
    elif r.source_id=='QLIB::RANK':raw=ranks[i];deps=list(range(max(0,i-4),i+1))
    elif r.source_id=='QLIB::KMID':raw=(values['close']-values['open'])/values['open']
    elif r.source_id=='FORMULAIC101:012':
     if i==0:reason='MISSING_PREVIOUS_SESSION'
     else:
      deps=[i-1,i];pc=value(n,p.calendar[i-1],'close');pv=value(n,p.calendar[i-1],'volume')
      if pc is None or pv is None:reason='MISSING_OR_INVALID_PREVIOUS_FIELD'
      else:
       change=values['volume']-pv;sign=1 if change>0 else -1 if change<0 else 0;raw=sign*-(values['close']-pc)
    elif r.source_id=='FORMULAIC101:101':
     if values['high']<max(values['low'],values['open'],values['close'])or values['low']>min(values['open'],values['close']):reason='OHLC_RELATION_INVALID'
     else:raw=(values['close']-values['open'])/(values['high']-values['low']+.001)
    elif r.source_id=='FORMULAIC101:033':raw=-(1-values['open']/values['close'])**1
    if raw is not None and not math.isfinite(raw):raw=None;reason='NONFINITE_OUTPUT'
    results.append({'source_id':r.source_id,'source_version':r.source_version,'project_version':r.project_version,'variant':r.variant,'origin':p.origin,'security_id':n,'period_id':d,'input_frequency':'daily','score_frequency':'daily','signal_available_at':p.availability[i],'raw':raw,'validity':'VALID'if raw is not None else'INVALID','reason':reason,'dependency_dates':[p.calendar[j]for j in deps],'full_denominator':None,'valid_denominator':None})
  if r.source_id=='FORMULAIC101:033':
   for d in p.calendar:
    rr=[x for x in results if x['period_id']==d];vv=[x['raw']for x in rr if x['raw']is not None]
    # PROJECT profile only. Full pool is validated before masking invalid rows.
    for x in rr:
     x['full_denominator']=len(rr);x['valid_denominator']=len(vv)
     if x['raw']is not None:
      less=sum(v<x['raw']for v in vv);equal=sum(v==x['raw']for v in vv);x['raw']=(less+(equal+1)/2)/len(vv)
  return results

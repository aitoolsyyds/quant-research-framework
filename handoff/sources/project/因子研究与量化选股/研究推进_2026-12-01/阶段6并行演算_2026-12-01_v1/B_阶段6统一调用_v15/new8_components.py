"""Shared component orchestration only. Original A/D operators own all formulas.
Caller supplies a validated prepared context; there is no source-file reader here.
"""
from pathlib import Path
from datetime import datetime,date
from fractions import Fraction
import importlib.util,json,sys,math
from contextlib import contextmanager
from functools import wraps

@contextmanager
def restored_import_path():
 before=list(sys.path)
 try:yield
 finally:sys.path[:]=before

def scoped_import_path(fn):
 @wraps(fn)
 def call(*a,**kw):
  with restored_import_path():return fn(*a,**kw)
 return call
from api import H,checked
N=H.parent

def load(name,path):
 p=Path(path);s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def bound_components(group):
 c=json.loads((H/'new8_contracts'/(group+'.json')).read_text());checked(c['adoption'])
 for r in c['records']:
  for p in r['component_refs']:checked(p)
 return c

@scoped_import_path
def ht_components(values,source_ids):
 """One HT state for phase/sine/mode, one MAMA state, no native intermediate substitution."""
 group='HT_MAMA_SHARED_FULL_STATE_V19';c=bound_components(group);allowed={r['source_id']for r in c['records']}
 if not set(source_ids)<=allowed:raise ValueError('EXACT_HT_MAMA_SOURCE_SET')
 if any(type(v)is not float or not math.isfinite(v)or v<=0 for v in values):
  return {sid:dict(state='HELD_REQUIRED_PREFIX_INPUT',components=[],source_calls=0)for sid in source_ids}
 folder=N/'A_HT证书与有理域修复_v19';sys.path.insert(0,str(folder));op=load('_B15_accepted_complete_HT_MAMA',folder/'full_state.py');computed={};out={}
 for sid in source_ids:
  kind='MAMA'if sid=='TALIB::MAMA'else'HT'
  if kind not in computed:computed[kind]=op.compute(values,kind)
  z=computed[kind];key='MAMA'if kind=='MAMA'else sid.split('::')[1];last=z['outputs'][-1]if z['outputs']else None
  out[sid]=dict(state='ENDPOINT_CERTIFICATES'if last else'HELD_INSUFFICIENT_PREFIX_LOOKBACK',components=[]if last is None else last[key],lookback=z['lookback'],observed_prefix_bars=len(values),kind=kind,full_state_shared_key=kind,history_outputs=len(z['outputs']))
 return out

@scoped_import_path
def monthly_components(rows,targets,month,clock):
 """D26 strict monthly view; full target/reference pool passed once, no price rebuild."""
 bound_components('D26_SHARED_MONTHLY_TARGET_CONTEXT');folder=N/'D_市场共享投影与消费runner_v26';sys.path.insert(0,str(folder));op=load('_B15_existing_D26_monthly',folder/'consumers.py');age,diagnostics,fam=op.monthly_outputs(rows,targets,month,clock,'V16_UNKNOWN_NOT_SOURCE_NULL_v1')
 return {'OSAP:2026.10:FirmAge':age,'OSAP:2026.10:FirmAgeMom':fam,'diagnostics_only':diagnostics}

@scoped_import_path
def fiscal_components(index,pools,clock_month,*,target_month='202012',rank_months=('201912','201812','201712','201612','201512'),RD_months=tuple('2020%02d'%i for i in range(1,13)),notices=(),notice_clock=None,decision_at=None):
 """Input index is original PreparedIndex; synth tests may supply an explicitly artificial provider.
 Pure predictors and original selection are reused. No old output or oracle is read.
 """
 bound_components('D24_SHARED_NATIVE_COHORT_INDEX');folder=N/'D_收入研发真实计算runner_v24';sys.path.insert(0,str(folder));op=load('_B15_existing_D24_predictors',folder/'predictors.py');op.numerical_context()
 def histories(m):
  at=clock_month(m);out={}
  for sid in index.data:
   rows=op.wide(index.select(sid,at));keep=[]
   for r in rows:
    try:ready=op.month(r['reportperiod'])+6<=m
    except(ValueError,TypeError):ready=True
    if ready:keep.append(r)
   out[sid]=keep
  return out
 def snap(m):return {sid:op.carrier(rows,m)for sid,rows in histories(m).items()}
 def mm(label):return op.month(label[:4]+'-'+label[4:]+'-01')
 previous=snap(mm(min(rank_months))-12);rankparts={}
 for label in sorted(rank_months):
  now=snap(mm(label));rankparts[label]=op.rank_cohort(now,previous,pools[label]);previous=now
 rdparts={};ambiguous={}
 for label in RD_months:
  cases=op.rd_cohort(histories(mm(label)),pools[label],mm(label))
  for r in cases:
   if r['reportperiod']is None:ambiguous[r['security_id'],label]=r
   else:rdparts[r['security_id'],r['reportperiod'],label]=r
 target=snap(mm(target_month));rankout=[];rdout=[]
 for sid in sorted(pools[target_month],key=lambda s:int(s.split(':')[1])):
  row,ss=target.get(sid,(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'));value,state,reason=op.weighted_rank([rankparts[x]for x in rank_months],sid,ss);parts=[rankparts[x][sid]for x in rank_months if sid in rankparts[x]];used=[cell for r in parts for cell in r['input_cells']]
  rankclocks=[cell['native_assumed_at']for cell in used if cell.get('native_assumed_at')]+[clock_month(mm(x))for x in rank_months]
  if row is not None:rankclocks +=[cell['assumed_available_at']for cell in row['cells'].values()if cell['assumed_available_at']]+[clock_month(op.month(row['reportperiod'])+6)]
  rankat=max(rankclocks,key=lambda x:datetime.fromisoformat(x))if rankclocks else None
  rankout.append(dict(latest_input_available_at=rankat,security_id=sid,value=value,state=state,reason=reason,input_cells=used,carrier=row,carrier_state=ss,historical_cohorts=list(rank_months)))
  r=None;rdstate='SOURCE_NULL';rdreason=ss;v=None
  if row is not None and ss=='VALID_CARRIER':
   base=op.period(op.month(row['reportperiod'])+6);r=rdparts.get((sid,row['reportperiod'],base),ambiguous.get((sid,base)))
   if r is None:rdreason='ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT'
   else:v=r['value'];rdstate='FINITE'if v is not None else'HELD'if r['state'].startswith('HELD')else'SOURCE_NULL';rdreason=r['reason']
  if ss.startswith('HELD'):rdstate='HELD'
  rdused=[]if r is None else r['current_input_cells']+[cell for annual in r.get('annual_inputs',[])for cell in annual['input_cells']];rdclocks=[cell['native_assumed_at']for cell in rdused if cell.get('native_assumed_at')]
  if r is not None:rdclocks.append(clock_month(op.month(r['reportperiod'])+6)if r['reportperiod']else decision_at)
  rdat=max(rdclocks,key=lambda x:datetime.fromisoformat(x))if rdclocks else None
  if notices and(notice_clock is None or decision_at is None):raise ValueError('NOTICE_CLOCK_AND_DECISION_REQUIRED')
  if v is not None:
   relevant=[n for n in notices if str(n['permaticker'])==sid.split(':')[1]];notice=op.carried_notice_reason(rdused,relevant,decision_at,notice_clock)
   if notice:v=None;rdstate='HELD';rdreason=notice
  rdout.append(dict(latest_input_available_at=rdat,security_id=sid,value=v,state=rdstate,reason=rdreason,cohort_record=r,carrier=row,carrier_state=ss))
 return {'OSAP:2026.10:MeanRankRevGrowth':rankout,'OSAP:2026.10:RDAbility':rdout,'cohort_count':dict(rank=len(rankparts),RD=len(RD_months))}

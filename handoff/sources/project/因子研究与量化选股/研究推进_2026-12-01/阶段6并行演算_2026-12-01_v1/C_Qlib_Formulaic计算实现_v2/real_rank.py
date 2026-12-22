"""REAL rank5 entry; no packet read until controller pins artificial entry and resources.
Reuses already accepted close grid only. No new source stocks projection.
"""
from pathlib import Path
from dataclasses import dataclass
import json,hashlib,csv,sys
from dispatcher import Calculator,checked
from oracle import expected
H=Path(__file__).resolve().parent
CONTROL=H.parents[2]/'中控/新中控接手_2026-12-01'
A=H.parent/'A_RSI真实输入修复_v1'
CAL=H.parents[1]/'阶段6计算正确性验收/B_RSI首批真实输入预检_v1/expected_sessions.csv'
CORE=('dispatcher.py','policy.json','oracle.py','real_rank.py')

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def prepare_real():
 ready=json.loads((H/'READY.json').read_text())
 for name,binding in ready['core_files'].items():checked(binding)
 release=json.loads((H/'run_contract.json').read_text())
 budget=json.loads(checked(release['memory_receipt']).read_text())
 if Path(release['memory_receipt']['path']).resolve()!=CONTROL/'Qlib组件进程内存预算修订_v1.json' or budget.get('status')!='CONTROLLER_REVISE_NEXT_RUN_TOTAL_RSS_BUDGET_NOT_RETROACTIVE_PASS' or budget.get('next_total_cap_bytes')!=512*1024**2:raise ValueError('ROOT_RESOURCE_REVISION_REQUIRED')
 for key in ['input_receipt','packet','calendar']:checked(release[key])
 ir=json.loads(Path(release['input_receipt']['path']).read_text())
 if Path(release['input_receipt']['path']).resolve()!=CONTROL/'并行首批RSI真实输入中控验收_v1.json' or ir.get('status')!='CONTROLLER_ACCEPTED_RSI_REAL_INPUT' or ir.get('stage')!=6:raise ValueError('ACCEPTED_REAL_INPUT_REQUIRED')
 if Path(release['packet']['path']).resolve()!=(A/'RSI_input_grid_REAL.parquet').resolve()or release['packet']['sha256']!='09db4ceb988c53786e79474619496f93e7ab46da95f44fab7917cfb11a1203da' or Path(release['calendar']['path']).resolve()!=CAL.resolve():raise ValueError('ONLY_ALREADY_ACCEPTED_GRID_AND_CALENDAR')
 if release['scope']!={'source_id':'QLIB::RANK','variant':'RANK5','native_ids':[107345,108317,108939],'endpoint':'2020-12-31','input_frequency':'daily','score_frequency':'daily','outputs':3}:raise ValueError('EXACT_REAL_RANK_SCOPE')
 return release

@dataclass(frozen=True)
class RealRankWindow:
 rows:tuple
 calendar:tuple
 closes:tuple
 availability:tuple
 security_ids:tuple
 snapshot:str
 model_id:str
 price_unit:str
 volume_unit:str
 origin:str='REAL'
 pool_manifest:dict=None

def calculate_real():
 release=prepare_real();c=Calculator();
 import resource
 baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 r=c.request('QLIB::RANK');c._guard(r)
 import pyarrow.parquet as pq
 with CAL.open()as f:calendar=list(csv.DictReader(f))
 dates=[x['session_date']for x in calendar]
 if len(dates)!=756 or dates!=sorted(set(dates))or dates[-1]!='2020-12-31':raise ValueError('PINNED_COMPLETE_CALENDAR')
 grid=pq.read_table(release['packet']['path']).to_pylist()
 if len(grid)!=2268:raise ValueError('COMPLETE_GRID_2268')
 ids=tuple('SHARADAR:'+str(i)for i in [107345,108317,108939]);rows=[];trace=[]
 for n in ids:
  rr=sorted([x for x in grid if x['native_security_id']==int(n.split(':')[1])],key=lambda x:x['session_date'])
  if [str(x['session_date'])[:10]for x in rr]!=dates:raise ValueError('FIXED_NATIVE_CALENDAR_KEYS')
  for i,x in enumerate(rr):
   if x['origin']!='REAL' or x['published_at']is not None or x['available_at']is not None:raise ValueError('REAL_ORIGIN_ACTUAL_UNKNOWN')
   if x['source_observation_present']and (x['native_security_id']!=int(n.split(':')[1])or x['parquet_physical_ordinal']is None):raise ValueError('SOURCE_NATIVE_LOCATOR')
   if i<751:continue
   present=x['source_observation_present'];mask=x['field_issue_mask'];valid=present and type(mask)is int and not(mask&776)
   if present and c.helpers.aware(x['assumed_available_at'].isoformat())!=c.helpers.aware(calendar[i]['assumed_available_at']):raise ValueError('REAL_OBSERVATION_ASSUMED_CLOCK')
   # Calendar slots remain even if observation absent; no source value imputed.
   rows.append({'origin':'REAL','security_id':n,'session_date':dates[i],'snapshot':x['source_snapshot_id']if present else 'sharadar-full-history-2026-12-01-fixed-snapshot','bar_close_at':calendar[i]['close_at'],'assumed_available_at':calendar[i]['assumed_available_at'],'values':{'close':x['close']},'valid':{'close':bool(valid)}})
   trace.append({'security_id':n,'date':dates[i],'source_present':present,'source_ordinal':x['parquet_physical_ordinal'],'mask':mask,'source_assumed_available_at':str(x['assumed_available_at'])})
 p=RealRankWindow(tuple(rows),tuple(dates[-5:]),tuple(x['close_at']for x in calendar[-5:]),tuple(x['assumed_available_at']for x in calendar[-5:]),ids,'sharadar-full-history-2026-12-01-fixed-snapshot','legacy-first-strictly-next-XNAS-session-close-v1-assumption',c.policy['price_unit'],c.policy['volume_unit'])
 # Reuse identical already-artificial-tested daily kernel; origin stays REAL.
 outputs=c._calculate_bound(r,p,5);answers=expected(r.source_id,p.rows,ids,p.calendar)
 outputs=[x for x in outputs if x['period_id']=='2020-12-31'];assert len(outputs)==3
 diffs=[]
 for x in outputs:
  e=answers[x['security_id'],x['period_id']]
  if (e is None)!=(x['raw']is None):raise ValueError('ORACLE_MASK_MISMATCH')
  diff=None if e is None else abs(x['raw']-float(e))
  if diff is not None and diff>1e-14:raise ValueError('ORACLE_RANK_DIFF')
  diffs.append({'security_id':x['security_id'],'expected_fraction':None if e is None else str(e),'absolute_diff':diff})
 prepare_real()
 return {'status':'SCOPED_REAL_RANK5_VALUES_PENDING_CONTROLLER','outputs':outputs,'oracle':diffs,'source_trace':trace,'packet_rows_read':2268,'window_rows':15,'new_stock_source_reads':0,'guard_decisions':c.decisions,'baseline_peak_after_calculator_bytes':baseline,'peak_bytes':__import__('resource').getrusage(__import__('resource').RUSAGE_SELF).ru_maxrss,'peak_increment_bytes':__import__('resource').getrusage(__import__('resource').RUSAGE_SELF).ru_maxrss-baseline,'packet_physical_bytes':Path(release['packet']['path']).stat().st_size,'active_window_rows':15}

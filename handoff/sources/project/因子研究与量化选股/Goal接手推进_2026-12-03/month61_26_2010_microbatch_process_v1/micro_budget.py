"""One conservative3600s logical-compute account, including old failed001/002; check budget separate."""
from micro_context import *
import math
TOTAL=3600.0

def account(next_index,*,require_remaining=True):
 p=doc(H/'PLAN.json');allowed={1,2}|{r['index']for r in p['segments']};rows=[];folder=STATE/'attempts'/ID
 for d in sorted(folder.glob('compute-*')):
  index=int(d.name.split('-')[1]);assert index in allowed and index<next_index,'UNEXPECTED_OR_CURRENT_COMPUTE_ATTEMPT_IN_BUDGET'
  assert(d/'exit.json').is_file(),'BUDGET_PRIOR_NATIVE_EXIT_UNKNOWN_STOP'
  e=doc(d/'exit.json');l=doc(d/'worker_launched.json');assert e['phase']=='compute'and e['attempt']==index and e['claim_token']==l['claim_token']and type(e['native_exit'])is int
  seconds=e['wall_seconds'];assert type(seconds)in(int,float)and math.isfinite(seconds)and seconds>=0,'BUDGET_DURATION_SCHEMA'
  rows.append(dict(index=index,native_exit=e['native_exit'],reason=e['reason'],seconds=seconds,exit=pin(d/'exit.json')))
 charged=sum(r['seconds']for r in rows);remaining=TOTAL-charged
 if require_remaining:assert remaining>0,'LOGICAL_COMPUTE_AGGREGATE_BUDGET_EXHAUSTED_NO_SPAWN'
 return dict(schema='MONTH61_SINGLE_LOGICAL_COMPUTE_WALL_BUDGET_V1',total_seconds=TOTAL,charged_seconds=charged,remaining_seconds=max(0.0,remaining),records=rows,includes_failed_segments=True,includes_old001_002=True,check_charged_here=False,source='ACTUAL_SUPERVISOR_EXIT_WALL_SECONDS',next_index=next_index)

def tighten(worker,original_timeout,remaining):
 assert type(remaining)in(int,float)and math.isfinite(remaining)and remaining>0 and float(original_timeout)==TOTAL
 if worker.phase=='compute':worker.deadline=min(worker.deadline,worker.deadline-float(original_timeout)+min(TOTAL,remaining))
 return worker

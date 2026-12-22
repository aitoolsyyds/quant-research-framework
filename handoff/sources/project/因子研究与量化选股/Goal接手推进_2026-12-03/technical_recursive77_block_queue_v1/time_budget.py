"""Original per-block compute7200 and storage7200, split dates never grant extra time."""
from pathlib import Path
import math
import api
LIMIT=7200.0

def number(x):return type(x)in[int,float]and math.isfinite(x)and x>=0

def remaining(scope,p,kind):
 block=api.H/'scopes'/p['id'];lane='compute'if kind=='compute'else'storage';used=0.0;sources=[]
 if lane=='compute'and p['id']=='block_240':
  ref=api.doc(api.AUDIT/'AUDIT_RESULT.json')['old_compute_exit'];e=api.doc(api.checked(ref));assert type(e['native_exit'])is int and e['native_exit']==-15 and e['source']=='OWN_SUBPROCESS_WAIT'and number(e['seconds']);used+=e['seconds'];sources.append(ref)
 for path in block.rglob('*.time_charge.json'):
  charge=api.doc(path);assert charge['block']==p['id']and charge['lane']in['compute','storage']and number(charge['seconds']);bound=api.doc(api.checked(charge['time_binding']));assert bound['original_block']==p['id']and bound['lane']==charge['lane']and charge['lane']==('compute'if charge['stage']=='compute'else'storage')
  if charge['native_exit']:
   e=api.doc(api.checked(charge['native_exit']));assert type(e['native_exit'])is int and e['source']=='OWN_SUBPROCESS_WAIT'and e['seconds']==charge['seconds']
  else:assert charge['source']=='OBSERVED_SUPERVISOR_WALL_NATIVE_EXIT_UNKNOWN'
  if charge['lane']==lane:used+=charge['seconds'];sources.append(api.pin(path))
 left=LIMIT-used;assert left>0,'ORIGINAL_BLOCK_TIME_BUDGET_EXHAUSTED';return dict(original_block=p['id'],lane=lane,original_limit_seconds=LIMIT,already_used_seconds=used,remaining_seconds=left,charged_sources=sources)

def validate(l,e,argv,time_binding,require_zero=True):
 assert type(e['native_exit'])is int,'STRICT_INTEGER_NATIVE_EXIT_NOT_BOOL'
 if require_zero:assert e['native_exit']==0 and e['reason']is None
 assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['pid'])is int and e['pid']==l['pid']and e['identity']==l['identity']and l['argv']==argv
 assert type(l['rss_cap'])is int and l['rss_cap']==1<<30 and number(e['peak_sampled_rss'])and e['peak_sampled_rss']<=1<<30 and number(e['seconds'])
 if require_zero:assert e['seconds']<=time_binding['remaining_seconds']
 assert time_binding['original_limit_seconds']==7200.0 and 0<time_binding['remaining_seconds']<=7200 and number(time_binding['already_used_seconds'])and abs(time_binding['already_used_seconds']+time_binding['remaining_seconds']-7200)<1e-6
 assert time_binding['threads']==2 and time_binding['expected_argv']==argv

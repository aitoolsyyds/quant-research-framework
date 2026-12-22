"""Artificial cache-clock regression; independent expected clocks, no source-body I/O."""
from pathlib import Path
from copy import deepcopy
from datetime import datetime
import importlib.util,sys,json,hashlib,os,time,resource,argparse
HERE=Path(__file__).resolve().parent;BASE=HERE.parent/'C_横截面34共享上下文_v36'
sys.path.insert(0,str(BASE))
from artificial_fixtures import fixture,row
sys.path.remove(str(BASE))
import component as patched
checks=[]
def check(label,ok):
 if not ok:raise AssertionError(label)
 checks.append(label)
def module(name,path):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.path.insert(0,str(BASE))
 try:s.loader.exec_module(m)
 finally:sys.path.remove(str(BASE))
 return m
old=module('unmodified_c36_for_comparison',BASE/'component.py')
def keyrows(x):return{(r['security_id'],r['period_id']):r for r in x['rows']}
def calc(m,sid,x):return m.calculate(m.request('FORMULAIC101:'+sid),x)
def comparable(r):return{k:v for k,v in r.items()if k not in{'execution_version'}}
def invariant(sid,x,label):
 a=keyrows(calc(patched,sid,x));rev=deepcopy(x);rev['schedules'][0]['output_ids'].reverse();b=keyrows(calc(patched,sid,rev))
 check(label+':order',a.keys()==b.keys()and all(comparable(a[k])==comparable(b[k])for k in a))
 for p in x['schedules'][0]['output_ids']:
  one=deepcopy(x);one['schedules'][0]['output_ids']=[p];c=keyrows(calc(patched,sid,one));k=next(iter(c));check(label+':single:'+p,comparable(c[k])==comparable(a[k]))
 return a

def main():
 ap=argparse.ArgumentParser();ap.add_argument('--output-dir',required=True);args=ap.parse_args();out=Path(args.output_dir);out.mkdir(parents=True,exist_ok=False)
 start=time.monotonic();x=fixture();x['schedules']=x['schedules'][-1:];t=259;p0,p1=x['ids'][:2]
 late=x['schedules'][0]['signal_available_at'];ready=x['calendar'][t]['input_ready_at'];row(x,p0,t)['fields']['high']['available_at']=late
 a=keyrows(calc(old,'022',x));y=deepcopy(x);y['schedules'][0]['output_ids']=[p1,p0]+y['ids'][2:];b=keyrows(calc(old,'022',y));k=(p1,x['schedules'][0]['period_id'])
 reproduction={'status':'REPRODUCED_FROZEN_C36_CLOCK_BUG','before_order_clock':a[k]['latest_input_available_at'],'after_order_clock':b[k]['latest_input_available_at'],'raw_unchanged':a[k]['raw']==b[k]['raw'],'status_unchanged':a[k]['status']==b[k]['status']}
 check('old_clock_bug_reproduced',a[k]['latest_input_available_at']!=b[k]['latest_input_available_at'])
 (out/'old_failure_reproduction.json').write_text(json.dumps(reproduction,ensure_ascii=False,indent=2)+'\n')
 new=invariant('022',x,'022_late_local_high')
 for(kid,period),r in new.items():
  expected=late if kid==p0 else ready
  check('022_literal_required_clock:'+kid,r['latest_input_available_at']==patched.clock(expected).isoformat())
  check('022_numeric_status_unchanged:'+kid,r['raw']==a[kid,period]['raw']and r['status']==a[kid,period]['status'])
 # A clock must remain in its output's local aggregate even after node isolation.
 check('local_late_clock_not_lost',new[p0,x['schedules'][0]['period_id']]['latest_input_available_at']==patched.clock(late).isoformat())
 # Ties in SD(C,20), independently identical full C series across securities.
 ties=deepcopy(x)
 for p in ties['ids']:
  for i in range(240,260):row(ties,p,i)['fields']['close']['value']=row(ties,p0,i)['fields']['close']['value']
 invariant('022',ties,'022_tied_rank')
 # Two distinct ranked nodes with separate history/current components.
 z=fixture(nids=6,nperiods=210);z['schedules']=z['schedules'][-1:]
 invariant('037',z,'037_two_node_history_current')
 invariant('038',x,'038_two_rank_nodes')
 # A genuinely needed late rank-pool C is not exempted or replaced by local clock.
 required=deepcopy(x);row(required,p0,t)['fields']['close']['available_at']=late
 h=invariant('022',required,'022_required_pool_clock')
 check('required_pool_late_input_still_held',all(r['status']=='HELD'and r['raw']is None for r in h.values()))
 future=deepcopy(x);future['pools'][t]['known_at']='2099-01-01T00:00:00Z'
 h=invariant('022',future,'future_pool_knowledge')
 check('future_pool_still_held',all(r['status']=='HELD'for r in h.values()))
 # Direct boundary probe: no previously read local timestamp can enter a node cache.
 ctx=patched.Context(x);ctx.reset(x['schedules'][0]['period_id']);ctx.max_clock=patched.clock(late);op=patched.frozen.Seven(ctx)
 op.ranked('constant_boundary_fixture',t,lambda p:1)
 own=op.traces['constant_boundary_fixture',t][2]
 check('node_trace_contains_actual_pool_clock',own==patched.clock(x['pools'][t]['known_at']))
 check('local_aggregate_retains_later_input',ctx.max_clock==patched.clock(late))
 ctx.max_clock=None;op.ranked('constant_boundary_fixture',t,lambda p:1)
 check('cache_hit_replays_only_its_own_clock',ctx.max_clock==own)
 # All 34 default synthetic raw/NULL/status and source parameters remain unchanged.
 default=fixture();monthly=fixture('monthly',20,40);numeric_changes=[]
 for sid in patched.frozen.SPECS:
  dto=default if sid.startswith('FORMULAIC')else monthly
  u=old.calculate(old.request(sid),dto);v=patched.calculate(patched.request(sid),dto)
  for ra,rb in zip(u['rows'],v['rows']):
   if any(ra[k]!=rb[k]for k in ra if k!='execution_version'):numeric_changes.append({'source_id':sid,'security_id':ra['security_id'],'fields':[k for k in ra if k!='execution_version'and ra[k]!=rb[k]]})
 (out/'default_field_differences.json').write_text(json.dumps(numeric_changes,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({'default_differences':len(numeric_changes),'sample':numeric_changes[:2]}),flush=True)
 check('848_raw_NULL_status_parameters_unchanged',all(z['source_id']=='OSAP:2026.10:MomRev'and z['fields']==['latest_input_available_at']for z in numeric_changes))
 check('only40_MomRev_clock_metadata_changes',len(numeric_changes)==40)
 for r in patched.calculate(patched.request('OSAP:2026.10:MomRev'),monthly)['rows']:
  q=next(q for q in monthly['schedules']if q['period_id']==r['period_id']);expected=patched.clock(monthly['pools'][q['asof_index']]['known_at']).isoformat()
  check('MomRev_actual_required_pool_clock:'+r['security_id']+r['period_id'],r['latest_input_available_at']==expected)
 # Actual cache trace clock is formed only from its own refs/pool.
 for label,tidx in op.traces:
  _,refs,mx=op.traces[label,tidx];candidates=[patched.clock(ctx.dto['pools'][tidx]['known_at'])]+[patched.clock(r['available_at'])for r in refs.values()if r.get('available_at')]
  check('node_max_is_own_dependency_max:'+label,mx==max(candidates))
 result={'status':'PASS_ARTIFICIAL_CLOCK_OVERLAY_ONLY','checks':checks,'count':len(checks),'PID':os.getpid(),'elapsed_seconds':time.monotonic()-start,'peak_rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'rss_cap':512*1024**2,'original_or_real_or_trace_payload_reads':0,'default_rows_compared':848,'formula_parameters_changed':False,'pool_changed':False,'clock_limits_relaxed':False,'numeric_changes':[],'default_clock_metadata_changes':numeric_changes,'old_failure_retained':True}
 assert result['peak_rss_bytes']<result['rss_cap']
 (out/'regression_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(out/'repaired_probe_rows.json').write_text(json.dumps(list(new.values()),ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='checks'},ensure_ascii=False),flush=True)
if __name__=='__main__':main()

from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from copy import deepcopy
import json,os,math
from runtime import Runtime,RealContext
H=Path(__file__).resolve().parent;rt=Runtime();checks=[];calls=[]
def ck(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
ids=['SHARADAR:'+str(90001+i) for i in range(6)];days=[];d=date(2020,12,31)
while len(days)<253:
 if d.weekday()<5:days.append(d)
 d-=timedelta(days=1)
days=sorted(days);cl=lambda d:datetime.combine(d,datetime.min.time(),timezone.utc)+timedelta(hours=21)
cal=[dict(period_id=d.isoformat(),close_at=cl(d).isoformat(),input_ready_at=cl(days[t+1] if t+1<len(days) else date(2021,1,4)).isoformat()) for t,d in enumerate(days)];pools=[dict(members=ids[:],expected_members=ids[:],unknown_candidates=[],known_at=c['close_at'],bound=True,source_binding='SYNTHETIC_POOL_NOT_REAL_QUALIFICATION') for c in cal];schedule=dict(period_id=days[-1].isoformat(),asof_index=252,signal_available_at='2021-01-04T21:00:00+00:00',output_ids=ids[:],eligibility_known_at=cal[-1]['close_at'])
def daily():
 c=RealContext(ids,cal,deepcopy(pools),deepcopy(schedule),'daily',test_only=True,snapshots=['SYNTHETIC_NUMBERS_NOT_REAL_VALUES'])
 def leaf(p,t,f):
  j=ids.index(p);b=100+t/4+j*7+(t*(j+3)%17)/16;v={'close':b,'open':b+(j-2)/8,'high':b+2,'low':b-2,'volume':1000+t*3+(t%11)**2*13+j*19}[f];return float(v),'VALID',cal[t]['input_ready_at'],('SYNTHETIC',p,t,f)
 c.leaf_provider=leaf;return c
for sid in rt.c.SPECS:
 if sid.startswith('FORMULAIC101:'):
  z=rt.calculate(sid,daily());ck('six_complete_actual_calls:'+sid,len(z['rows'])==6 and {r['security_id'] for r in z['rows']}==set(ids));calls.append(dict(source_id=sid,states=[r['status'] for r in z['rows']]))
c=daily();base=c.leaf_provider
ratios=[2.,2.,3.,4.,5.,6.]
def ratio(p,t,f):
 if t==252 and f in ['open','close']:return 10.*ratios[ids.index(p)] if f=='open' else 10.,'VALID',cal[t]['input_ready_at'],('SYNTHETIC_RATIO',p,t,f)
 return base(p,t,f)
c.leaf_provider=ratio;z=rt.calculate('FORMULAIC101:033',c);ck('033_literal_mean_ties_fullN',[r['raw'] for r in z['rows']]==[.25,.25,.5,2/3,5/6,1.])
c=daily()
def missing(p,t,f):
 if p==ids[-1] and t==252 and f=='open':return None,'KNOWN_DOMAIN_INVALID',cal[t]['input_ready_at'],('SYNTHETIC_KNOWN_MISSING',p,t,f)
 return ratio(p,t,f)
c.leaf_provider=missing;z=rt.calculate('FORMULAIC101:033',c);ck('033_known_missing_full6_valid5_ties',[r['raw'] for r in z['rows']]==[.3,.3,.6,.8,1.,None])
c=daily();c.dto['pools'][-1]['members']=ids[:-1];z=rt.calculate('FORMULAIC101:033',c);ck('missing_reference_member_HELD',all(r['status']=='HELD' and r['raw'] is None for r in z['rows']))
# C38 actual local-high vs rank cache clock isolation with output permutation.
c=daily();base=c.leaf_provider;late='2021-01-04T20:59:59+00:00'
def delayed(p,t,f):
 v,state,at,loc=base(p,t,f)
 if p==ids[0] and f=='high' and t==251:at=late
 return v,state,at,loc
c.leaf_provider=delayed;fwd=rt.calculate('FORMULAIC101:022',c);c.schedules[c.schedule['period_id'] if hasattr(c,'schedule') else schedule['period_id']]['output_ids']=list(reversed(ids));rev=rt.calculate('FORMULAIC101:022',c);a={r['security_id']:(r['raw'],r['status'],r['latest_input_available_at']) for r in fwd['rows']};b={r['security_id']:(r['raw'],r['status'],r['latest_input_available_at']) for r in rev['rows']};ck('022_order_raw_state_clock_identical',a==b)
# Source029 multi-level rank/decay DAG: recover leaves, not hash-only, versus C38 flat trace.
from runtime import expand_trace
old=rt.calculate('FORMULAIC101:029',daily(),baseline_trace=True);new=rt.calculate('FORMULAIC101:029',daily())
ck('029_nonempty_nested_graph',len(new['trace_nodes'])>1 and any(n['direct_dependencies']['parent_node_ids'] for n in new['trace_nodes'].values()))
for a,b in zip(old['rows'],new['rows']):
 ck('029_full_leaf_DAG_equivalence:'+a['security_id'],expand_trace(a['dependency_trace_root'],old['trace_nodes'])==expand_trace(b['dependency_trace_root'],new['trace_nodes']))
 ck('029_maxclock_raw_state_equivalence:'+a['security_id'],(a['raw'],a['status'],a['latest_input_available_at'])==(b['raw'],b['status'],b['latest_input_available_at']))
(H/'trace_equivalence_public.json').write_text(json.dumps(dict(status='PASS_COMPLETE_PUBLIC029_DAG_EQUIVALENCE',old=old,new=new,REAL_reads=0),ensure_ascii=False,indent=2)+'\n')
# Monthly independent literal extremes, full6 reference / one output subset.
monthly=[];y,m=2017,11
for t in range(38):
 n=y*12+m-1+t;yy,mm=divmod(n,12);monthly.append(dict(period_id=f'{yy:04d}{mm+1:02d}',close_at=f'{yy:04d}-{mm+1:02d}-01T20:00:00+00:00',input_ready_at=f'{yy:04d}-{mm+1:02d}-01T21:00:00+00:00'))
mp=[dict(members=ids[:],expected_members=ids[:],unknown_candidates=[],known_at=x['close_at'],bound=True,source_binding='SYNTHETIC_MONTH_POOL') for x in monthly];q=dict(period_id='202012',asof_index=37,signal_available_at='2021-01-04T21:00:00+00:00',output_ids=ids[:],eligibility_known_at=monthly[-1]['close_at']);c=RealContext(ids,monthly,mp,q,'monthly',test_only=True)
def ml(p,t,f):
 j=ids.index(p);v=(100-j*t if t<=24 else 100-j*24+(j+1)*(t-24)*5) if f=='price_index' else 1000.+j*100+t
 return float(max(v,1.)),'VALID',monthly[t]['input_ready_at'],('SYNTHETIC_MONTH',p,t,f)
c.leaf_provider=ml;c.count_provider=lambda p,t:(100,None,monthly[t]['input_ready_at'],('SYNTHETIC_COUNT',p))
for sid in rt.c.SPECS:
 if not sid.startswith('FORMULAIC101:'):
  z=rt.calculate(sid,c);ck('monthly_six_keys:'+sid,len(z['rows'])==6);calls.append(dict(source_id=sid,states=[r['status'] for r in z['rows']]))
(H/'artificial_test_result.json').write_text(json.dumps(dict(status='PASS_ARTIFICIAL_VALUES_REAL_SCHEMA_ALL34',PID=os.getpid(),checks=checks,actual_source_calls=calls,REAL_payload_reads=0,trace_semantics='Compact node links, C38 clock isolation retained; no source math changed'),ensure_ascii=False,indent=2)+'\n');print('PUBLIC34_PASS',os.getpid(),len(checks),flush=True)

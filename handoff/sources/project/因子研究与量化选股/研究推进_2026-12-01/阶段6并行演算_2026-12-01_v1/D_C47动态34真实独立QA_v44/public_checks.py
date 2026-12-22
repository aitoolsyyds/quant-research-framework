"""Independent new synthetic context probes; no REAL payload loading."""
from pathlib import Path
from copy import deepcopy
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction
import sys,json,os
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;C=H.parent/'C_REAL动态截面34接入_v47';sys.path.insert(0,str(C))
from native033_overlay import NativeRuntime
from runtime import RealContext
rt=NativeRuntime();ids=['SHARADAR:'+str(880100+i)for i in range(5)];days=[];d=date(2020,12,31)
while len(days)<253:
 if d.weekday()<5:days.append(d)
 d-=timedelta(days=1)
days.sort();cal=[]
for i,d in enumerate(days):
 ready=days[i+1]if i<252 else date(2021,1,4)
 cal.append(dict(period_id=str(d),close_at=str(d)+'T21:00:00+00:00',input_ready_at=str(ready)+'T21:00:00+00:00'))
pools=[dict(members=ids[:],expected_members=ids[:],unknown_candidates=[],known_at=c['close_at'],bound=True,source_binding='D44_SYNTHETIC_COMPLETE')for c in cal]
schedule=dict(period_id='2020-12-31',asof_index=252,signal_available_at='2021-01-04T21:00:00+00:00',output_ids=ids[:],eligibility_known_at=cal[-1]['close_at'])
def context():
 c=RealContext(ids[:],deepcopy(cal),deepcopy(pools),deepcopy(schedule),'daily',test_only=True)
 def leaf(p,t,f):
  j=ids.index(p);v=100+(t+1)*(j+1)/17+((t*t+3*j)%19)/13
  values=dict(close=v,open=v+(j-2)/4,high=v+3,low=v-3,volume=1000+11*t+(t%13)**2+17*j)
  if t==252 and f in ['open','close']:values[f]=8*([1,1,2,4,8][j]if f=='open'else 1)
  return float(values[f]),'VALID',cal[t]['input_ready_at'],('D44_SYNTHETIC',p,t,f)
 c.leaf_provider=leaf;return c
checks=[]
def ck(n,v):
 assert v,n
 checks.append(n)
def sig(z):return {x['security_id']:(x['raw'],x['status'],x['latest_input_available_at'],x['exact_fraction'])for x in z['rows']}
spy=[];orig=rt.c.CORE33.calculate
rt.c.CORE33.calculate=lambda rows,keys:(spy.append([r['security_id']for r in rows])or orig(rows,keys))
z=rt.calculate('FORMULAIC101:033',context());ck('native033 untouched keys passed to purecore',spy==[ids]);rt.c.CORE33.calculate=orig
ck('tie fullpool literal',[r['raw']for r in z['rows']]==[.3,.3,.6,.8,1.]);ck('overlay execution version',all(r['execution_version']=='C47_REAL_NATIVE033_KEY_BOUNDARY_V1_1'for r in z['rows']))
c=context();base=c.leaf_provider
c.leaf_provider=lambda p,t,f:(None,'SOURCE_NULL',cal[t]['input_ready_at'],('D44_NULL',p,t,f))if p==ids[-1]and t==252 and f=='open'else base(p,t,f)
z=rt.calculate('FORMULAIC101:033',c);ck('known NULL excludes only numerical denominator',[r['raw']for r in z['rows']]==[.375,.375,.75,1.,None]and z['rows'][-1]['status']=='NULL')
for name,state,at in [('held','UNRESOLVED_QUALITY',cal[-1]['input_ready_at']),('future','VALID','2021-01-05T21:00:00+00:00'),('unit','UNKNOWN_UNIT',cal[-1]['input_ready_at'])]:
 c=context();base=c.leaf_provider
 c.leaf_provider=lambda p,t,f,base=base,state=state,at=at:(1.,state,at,('D44_BOUNDARY',p,t,f))if p==ids[-1]and t==252 and f=='open'else base(p,t,f)
 z=rt.calculate('FORMULAIC101:033',c);ck(name+' unknown reference member retains fullpool HELD',all(r['status']=='HELD'and r['raw']is None for r in z['rows']))
c=context();c.dto['pools'][-1]['members']=ids[:-1];z=rt.calculate('FORMULAIC101:033',c);ck('missingmember not silently smallerpool',all(r['status']=='HELD'for r in z['rows']))
a=rt.calculate('FORMULAIC101:033',context());c=context();c.schedules['2020-12-31']['output_ids']=list(reversed(ids));z=rt.calculate('FORMULAIC101:033',c);ck('output order invariant',sig(a)==sig(z))
def expand(root,nodes):
 out=set();seen=set()
 def walk(r):
  for f,rows in r['leaf_ranges'].items():
   for p,ranges in rows:
    for lo,hi in ranges:out.update((p,t,f)for t in range(lo,hi+1))
  for n in r['parent_node_ids']:
   assert n in nodes
   if n not in seen:seen.add(n);walk(nodes[n]['direct_dependencies'])
 walk(root);return out
z=rt.calculate('FORMULAIC101:029',context());ck('multilevel029 actual graph',len(z['trace_nodes'])>1 and any(v['direct_dependencies']['parent_node_ids']for v in z['trace_nodes'].values()))
for r in z['rows']:
 leaves=expand(r['dependency_trace_root'],z['trace_nodes']);ck('expanded leaf range native calendar '+r['security_id'],bool(leaves)and all(p in ids and 0<=t<253 and f in ['open','close','volume','high','low']for p,t,f in leaves))
(H/'public_result.json').write_text(json.dumps(dict(status='PASS_INDEPENDENT_PUBLIC_BOUNDARIES',PID=os.getpid(),checks=checks,real_payload_reads=0,original_source_reads=0,synthetic=True),ensure_ascii=False,indent=2)+'\n')
print('PUBLIC_PASS',os.getpid(),len(checks),flush=True)

"""ARTIFICIAL 029: independent exact source expression and complete dynamic pools."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction as Q
from decimal import Decimal,localcontext
from copy import deepcopy
from unittest.mock import patch
import json,hashlib,subprocess,time,resource,os
import sys
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v7')
from api import H,PROJECT,Registry,calculate_batch
from approved_roots import BUNDLED_PIN as ROOT_PIN
from prepared_adapter import COLUMNS
F=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/多时期SMA与EMA人工接口中控重放_v1/cross_v7/fixtures');F.mkdir(parents=True,exist_ok=True)
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
ids=['ARTIFICIAL:'+str(920001+i)for i in range(4)];days=[];d=date(2018,1,2)
while len(days)<100:
 if d.weekday()<5:days.append(d)
 d+=timedelta(days=1)
clock=lambda d:datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc).isoformat()
scores=[dict(period_id='201802',observation_cutoff=days[41].isoformat(),signal_at=clock(days[42])),dict(period_id='201803',observation_cutoff=days[62].isoformat(),signal_at=clock(days[63]))]
r=Registry();source='FORMULAIC101:029';rt=r.routes(source)[0];call=r.call(source,source_version=r.data['records'][source]['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key'))
def make(name,length=70,gap=False,only_period=None):
 folder=F/name;folder.mkdir(exist_ok=True);calendar=[dict(date=d.isoformat(),bar_close_at=clock(d),assumed_available_at=clock(days[i+1]))for i,d in enumerate(days[:length])]
 pools={x['date']:ids[:3]if i<20 or i==38 or 57<=i<=62 else ids[:]for i,x in enumerate(calendar)};ss=[s for s in scores if only_period is None or s['period_id']==only_period]
 pool=dict(origin='ARTIFICIAL',qualification_version='ARTIFICIAL_DECLARED_DYNAMIC_HISTORY_V1',dates=[x['date']for x in calendar],members_by_date=pools,expected_count_by_date={d:len(p)for d,p in pools.items()},knowledge_at_by_date={x['date']:x['bar_close_at']for x in calendar},endpoint_ids_by_period={s['period_id']:pools[s['observation_cutoff']]for s in ss});pp=folder/'pool.json';put(pp,pool)
 scope=dict(version='ARTIFICIAL_SCOPED_CONTEXT_V1',origin='ARTIFICIAL',security_ids=ids,observation_start=calendar[0]['date'],observation_end=calendar[-1]['date'],signal_schedule=ss,input_frequency='daily',score_frequency='monthly',warmup=dict(mode='FINITE_DYNAMIC_POOL',window_units='input_bars',minimum_bars=12,missing_policy='COMPLETE_HISTORICAL_POOLS_NO_COMPRESSION'),price_basis='SNAPSHOT_SPLIT_ADJUSTED_CLOSE',unit='USD_PER_SNAPSHOT_SPLIT_SHARE',clock_model_id='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE',pool_binding=dict(version='ARTIFICIAL_FULL_DYNAMIC_POOL_V1',manifest=pin(pp)))
 rows=[]
 for k,identity in enumerate(ids):
  for i,x in enumerate(calendar):
   missing=gap and k==0 and i==37;value=100+k*10+((i+k*3)%7)**2+i*(k+1)
   rows.append(dict(security_id=identity,date=x['date'],close=None if missing else value,quality='CACHE_GAP'if missing else'VALID',observed=not missing,actual_available_at=None,assumed_available_at=x['assumed_available_at'],source_ordinal=None if missing else k*length+i,snapshot_id='ARTIFICIAL_CS029_V1'))
 payload=folder/'input.json';put(payload,rows);manifest=dict(schema='SUPPLIED_PREPARED_INPUT_V1',origin='ARTIFICIAL',snapshot_id='ARTIFICIAL_CS029_V1',scope=scope,columns=COLUMNS,rows=len(rows),payload=pin(payload),calendar=calendar);mp=folder/'manifest.json';put(mp,manifest)
 return scope,pin(mp),rows,pool

def independent(rows,pool,schedule):
 # No producer kernel/rank/metadata code is imported by this answer.
 dates=pool['dates'];values={(x['security_id'],dates.index(x['date'])):Q(x['close'])if x['observed']and x['quality']=='VALID'and x['close']is not None and x['close']>0 else None for x in rows};members=[pool['members_by_date'][d]for d in dates]
 def rank(v):
  ok=[x for x in v.values()if x is not None];return{k:None if x is None else Q(2*sum(y<x for y in ok)+sum(y==x for y in ok)+1,2*len(ok))for k,x in v.items()}
 def delta(p,t):
  a=values.get((p,t));b=values.get((p,t-5));return None if a is None or b is None else a-b
 cache={}
 def inner(t):
  if t not in cache:
   first=rank({p:delta(p,t)for p in members[t]});second=rank({p:None if x is None else-x for p,x in first.items()});cache[t]=rank(second)
  return cache[t]
 outer_cache={}
 def outer(t):
  if t not in outer_cache:
   z={}
   for p in members[t]:
    a=inner(t).get(p);b=inner(t-1).get(p);z[p]=None if a is None or b is None else min(a,b)
   # Source log+L1 normalization rank identity, with exact all-log-zero undefined case.
   outer_cache[t]=rank(z)if any(x is not None and x!=1 for x in z.values())else{p:None for p in members[t]}
  return outer_cache[t]
 result={}
 for s in schedule:
  t=dates.index(s['observation_cutoff'])
  for p in pool['endpoint_ids_by_period'][s['period_id']]:
   xx=[outer(k).get(p)for k in range(t-4,t+1)];returns=[]
   for k in range(t-10,t-5):
    a=values.get((p,k));b=values.get((p,k-1));returns.append(None if a is None or b is None else-(a/b-1))
   if any(x is None for x in xx+returns):v=None
   else:
    last=returns[-1];tr=Q(2*sum(x<last for x in returns)+sum(x==last for x in returns)+1,2*len(returns));v=min(xx)+tr
   result[p,s['period_id']]=v
 return result

def compare(rows,expect):
 assert len(rows)==len(expect)and len({(x.security_id,x.period_id,x.component_id)for x in rows})==len(rows)
 assert {(x.security_id,x.period_id)for x in rows}==set(expect)
 for x in rows:
  q=expect[x.security_id,x.period_id]
  if q is None:assert x.raw_value is None and x.value_status=='BOUND_DEPENDENCY_OR_SOURCE_DOMAIN_INVALID'
  else:
   with localcontext()as ctx:ctx.prec=100;exact=Decimal(q.numerator)/Decimal(q.denominator);assert isinstance(x.raw_value,Decimal)and abs(x.raw_value-exact)<Decimal('1e-70')and x.value_status=='VALID'
  assert x.latest_input_available_at==next(s['signal_at']for s in scores if s['period_id']==x.period_id)
start=time.monotonic();scope,binding,inputs,pool=make('base_input');expected=independent(inputs,pool,scores);out,rr=calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=ROOT_PIN,artifact_root=str(F/'whole'),resume=False),registry=r);compare(out,expected);assert len(out)==7
nodes=[node for proof in rr[0]['pool_proofs']for node in proof['intermediate_nodes']];assert len(nodes)>0 and all(x['full_denominator']==pool['expected_count_by_date'][x['date']]for x in nodes)
checks=[dict(test='new4IDs_two_periods_dynamic_intermediate_pool_exact_expression',status='PASS',receipt=rr[0],oracle={str(k):str(v)if v is not None else None for k,v in expected.items()})]
# Endpoint-only/full-fixed reference is observably wrong, not just a renamed pool.
static=deepcopy(pool);static['members_by_date']={d:ids[:]for d in pool['dates']};reference=independent(inputs,static,scores);assert any(reference[k]!=v for k,v in expected.items());checks.append(dict(test='endpoint_pool_substitution_changes_answer',status='PASS'))
sc,b,inp,pl=make('future_input',90);future,fr=calculate_batch([call],scope=sc,input_manifest=b,execution=dict(root_authorization=ROOT_PIN,artifact_root=str(F/'future'),resume=False),registry=r);compare(future,expected);checks.append(dict(test='future_append_invariant',status='PASS'))
chunk=[]
for s in scores:
 sc,b,inp,pl=make('chunk_input_'+s['period_id'],only_period=s['period_id']);o,_=calculate_batch([call],scope=sc,input_manifest=b,execution=dict(root_authorization=ROOT_PIN,artifact_root=str(F/('chunk_'+s['period_id'])),resume=False),registry=r);chunk+=o
compare(chunk,expected);checks.append(dict(test='whole_vs_period_chunks_same_full_dynamic_history',status='PASS'))
sc,b,inp,pl=make('gap_input',gap=True);o,gr=calculate_batch([call],scope=sc,input_manifest=b,execution=dict(root_authorization=ROOT_PIN,artifact_root=str(F/'gap'),resume=False),registry=r);compare(o,independent(inp,pl,scores));checks.append(dict(test='local_missing_bar_retained_complete_pool_no_compression',status='PASS'))
request=dict(calls=[call],scope=scope,input_manifest=binding,execution=dict(root_authorization=ROOT_PIN,artifact_root=str(F/'resume'),resume=False,artificial_interrupt_after_commits=1));qp=F/'interrupt_request.json';put(qp,request);command=[str(PROJECT/'.venv-qlib/bin/python'),'-B','-c',"import json,sys;from api import calculate_batch;calculate_batch(**json.load(open(sys.argv[1])))",str(qp)];p=subprocess.run(command,cwd=H,text=True,capture_output=True);(F/'interrupt_stderr.txt').write_text(p.stderr);assert p.returncode==1 and'ARTIFICIAL_INJECTED_INTERRUPT_AFTER_ATOMIC_COMMIT'in p.stderr
before=pin(F/'resume/part_201802.json');o,rs=calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=ROOT_PIN,artifact_root=str(F/'resume'),resume=True),registry=r);compare(o,expected);assert before==pin(F/'resume/part_201802.json')and rs[0]['commits'][0]['resumed']and len(rs[0]['pool_proofs'])==2;checks.append(dict(test='actual_child_exit1_same_binding_resume_full_node_proof',status='PASS',child_exit=1,receipt=rs[0]))
# Exact complete pool and clock refusals before the payload hash/open.
original=Path.read_bytes;payload=Path(json.loads(Path(binding['path']).read_text())['payload']['path']);attempts=[]
def watch(p):
 if p.resolve()==payload.resolve():attempts.append(str(p));raise RuntimeError('DATA_TOUCHED')
 return original(p)
for label,mutate in [('pool_missing_member_count',lambda p:p['members_by_date'][days[38].isoformat()].pop()),('pool_knowledge_future',lambda p:p['knowledge_at_by_date'].__setitem__(days[38].isoformat(),'2030-01-01T21:00:00+00:00')),('wrong_endpoint_output_ids',lambda p:p['endpoint_ids_by_period'].__setitem__('201802',ids[:2]))]:
 pp=deepcopy(pool);mutate(pp);path=F/(label+'_pool.json');put(path,pp);sc=deepcopy(scope);sc['pool_binding']['manifest']=pin(path);m=json.loads(Path(binding['path']).read_text());m['scope']=sc;mp=F/(label+'_manifest.json');put(mp,m)
 with patch.object(Path,'read_bytes',watch):
  try:calculate_batch([call],scope=sc,input_manifest=pin(mp),execution=dict(root_authorization=ROOT_PIN,artifact_root=str(F/label),resume=False),registry=r)
  except (ValueError,AssertionError)as exc:checks.append(dict(test=label,status='PASS',error=str(exc),payload_reads=len(attempts)))
  else:raise AssertionError('UNEXPECTED_POOL_ACCEPT')
 assert not attempts
put(F/'result.json',dict(status='PASS_ARTIFICIAL_S4_FORMULAIC029_ONLY',origin='ARTIFICIAL',checks=checks,input_rows=len(inputs),input_bytes=json.loads(Path(binding['path']).read_text())['payload']['bytes'],new_real_body_reads=0,PID=os.getpid(),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,not_all518_scoped=True));print('PASS_ARTIFICIAL_S4',len(checks))

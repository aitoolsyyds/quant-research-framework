"""Independent C47 QA. No production numeric import or REAL reader invocation."""
import os
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS']:os.environ[k]='2'
from pathlib import Path
from fractions import Fraction as F
from collections import Counter
from bisect import bisect_left,bisect_right
from datetime import datetime
import sys,json,hashlib,io,math,time,resource,gc,csv,gzip
sys.dont_write_bytecode=True
import numpy as np,pyarrow as pa,pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
H=Path(__file__).resolve().parent;C=H.parent/'C_REAL动态截面34接入_v47';plan=json.loads((H/'read_plan.json').read_text());start=time.monotonic();ledger=[];checks=Counter();seen=set();caps=plan['caps'];cost=Counter();phase='START'
assert json.loads((H/'public_result.json').read_text())['real_payload_reads']==0
pins={x['path']:x for x in plan['members']};pins.update({x['path']:x for x in plan['original_accepted_cache_samples']})
def ck(name,v,n=1):
 if not v:raise AssertionError(name)
 checks[name]+=n

def read(path,domain):
 p=Path(path);key=str(p);ck('NO_REAL_OBJECT_REOPEN',key not in seen);seen.add(key);pin=pins[key];b=p.read_bytes();cost[domain]+=len(b)
 if cost[domain]>caps[domain]:raise RuntimeError('READ_CAP_'+domain)
 sha=hashlib.sha256(b).hexdigest();ck('PIN',len(b)==pin['bytes']and sha==pin['sha256']);ledger.append(dict(path=key,bytes=len(b),sha256=sha,domain=domain,opens=1));return b

def obj(path,domain='current_and_metadata'):return json.loads(read(path,domain))
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

def commit(stage,**kw):
 if rss()>caps['RSS']:raise RuntimeError('OBSERVED_RSS1GIB')
 (H/'progress.json').write_text(json.dumps(dict(stage=stage,PID=os.getpid(),RSS=rss(),bytes=cost,**kw),ensure_ascii=False,indent=2)+'\n');print(stage,dict(cost),rss(),flush=True)

def rank(vs):
 ordered=sorted(v for v in vs.values()if v is not None);N=len(ordered)
 return {p:None if v is None else F(bisect_left(ordered,v)+bisect_right(ordered,v)+1,2*N)for p,v in vs.items()}
def close(a,b):return (a is None and b is None)or(a is not None and b is not None and math.isclose(float(a),float(b),rel_tol=2e-11,abs_tol=2e-12))
def pearson(xs,ys):
 if any(x is None for x in xs+ys):return None
 n=len(xs);mx=sum(xs)/n;my=sum(ys)/n;vx=sum((x-mx)**2 for x in xs);vy=sum((y-my)**2 for y in ys)
 return None if vx==0 or vy==0 else float(sum((x-mx)*(y-my)for x,y in zip(xs,ys)))/math.sqrt(float(vx*vy))
try:
 phase='LOAD_PREPARED'
 manifest=json.loads((C/'delivery_manifest.json').read_text());ck('EXACT_FROZEN_MANIFEST',hashlib.sha256((C/'delivery_manifest.json').read_bytes()).hexdigest()==plan['manifest_sha256'])
 for p in manifest['files']:ck('PRE_STAT',Path(p['path']).stat().st_size==p['bytes'])
 cfg=obj(C/'readset_plan.json');effective=obj(C/'effective_interface.json');datasets={};sources={};trace_checks={};schemas={}
 for fr in ['daily','monthly']:
  root=C/(fr+'_run1');axes=obj(root/'prepared_axes.json','prepared');arrays=dict(np.load(io.BytesIO(read(root/'prepared_inputs.npz','prepared')),allow_pickle=False));datasets[fr]=(axes,arrays)
  ck(fr+'_AXIS_NATIVE',len(axes['native_axis'])==len(set(axes['native_axis']))and all(p.startswith('SHARADAR:')and int(p[9:])>0 for p in axes['native_axis']))
  sched=next(iter(axes['schedule'].values()));ck(fr+'_OUTPUT2590',len(sched['output_ids'])==len(set(sched['output_ids']))==2590)
  ck(fr+'_ARRAY_NATIVE',list(arrays['native_ids'])==[int(p.split(':')[1])for p in axes['native_axis']]);ck(fr+'_DATES',len(axes['calendar'])==(253 if fr=='daily'else 38))
  ioobj=obj(root/'input_IO.json');ck(fr+'_ACTUAL_CACHE_OPEN_LEDGER',len(ioobj['reads'])==(71 if fr=='daily'else 68)and all(r['opens']==1 for r in ioobj['reads'])and ioobj['bytes']==cfg[fr+'_bytes'])
  ck(fr+'_SOURCE_BODY_IS_NOT_CACHE',ioobj['source_original_reads']==0)
 commit('PREPARED_FIXED')
 # Original accepted-cache sampling is data, never old factor answers.
 phase='CACHE_SAMPLE';cache={}
 for pin in plan['original_accepted_cache_samples']:
  raw=read(pin['path'],'cache');name=Path(pin['path']).name
  if name.endswith('.parquet'):cache[pin['path']]=pq.read_table(pa.BufferReader(raw))
  elif name.endswith('.gz'):cache[pin['path']]=list(csv.DictReader(io.StringIO(gzip.decompress(raw).decode())))
  elif name.endswith('.csv'):cache[pin['path']]=list(csv.DictReader(io.StringIO(raw.decode())))
  else:cache[pin['path']]=json.loads(raw)
 da,A=datasets['daily'];di={p:i for i,p in enumerate(da['native_axis'])};dates={x['period_id']:t for t,x in enumerate(da['calendar'])};MASK=dict(open=897,high=898,low=900,close=776,volume=784);npoints=0
 tab=cache[cfg['daily_readset'][0]['path']]
 for rr in tab.to_pylist():
  p=rr['security_id'];day=str(rr['date'])
  if p not in di or day not in dates:continue
  i,t=di[p],dates[day];ck('DAILY_ORDINAL',int(A['ordinals'][i,t])==rr['parquet_physical_ordinal']);ck('DAILY_NATIVE_CONTEXT',p=='SHARADAR:'+str(rr['native_security_id'])and rr['origin']=='REAL'and rr['unit_version']==cfg['unit_version']and rr['source_snapshot_id']==cfg['source_snapshot_id']and rr['source_file_id']==cfg['source_file_id']);ck('UNKNOWN_ACTUAL_TIMESTAMP',rr['published_at']is None and rr['available_at']is None)
  ck('DAILY_MASK',int(A['field_issue_mask'][i,t])==rr['field_issue_mask']);expectedbad=rr['assumed_available_at']is None or datetime.fromisoformat(str(rr['assumed_available_at']))!=datetime.fromisoformat(da['calendar'][t]['input_ready_at']);ck('DAILY_CLOCK',bool(A['bad_clock'][i,t])==expectedbad)
  for f in MASK:
   v=float(A[f][i,t]);w=rr[f];ck('DAILY_EXACT_FLOAT',math.isnan(v)if w is None else v==float(w));ck('DAILY_PURPOSE_MASK',rr[f+'_purpose_quality_ready']==((rr['field_issue_mask']&MASK[f])==0));npoints+=1
 # Exact unit readiness from approved unit metadata, no new scale conversion.
 ub=next(v for p,v in cache.items()if Path(p).name=='unit_metadata.json');units={r['native_security_id']:r for r in ub};scaffold=next(v for p,v in cache.items()if Path(p).name=='input_unit_scaffold.parquet');ud={(r['native_security_id'],r['date']):r['common_input_unit_ready']for r in scaffold.to_pylist()};unitchecks=0
 for p,i in di.items():
  pid=int(p.split(':')[1]);u=units.get(pid)
  for t,c in enumerate(da['calendar']):
   d=c['period_id'];v=int(not u['explicit_unit_class']and(u['common_unit_start']is None or d>=u['common_unit_start']))if u else int(ud[pid,d])if(pid,d)in ud else -1
   ck('DAILY_UNIT_STATE',int(A['common_unit_ready'][i,t])==v);unitchecks+=1
 # Reference roster reconstruction from accepted declarations, separately from output IDs.
 poolmap={}
 for pin in cfg['daily_readset'][64:]:
  if Path(pin['path']).name!='pool_schedule.json':continue
  x=cache[pin['path']];pp={d:r['eligible_native_ids']for d,r in x['pools'].items()}if'pools'in x else x['historical_pools']
  for d,ps in pp.items():
   v={'SHARADAR:'+str(q)for q in ps}
   if d in poolmap:ck('REPEATED_ROSTER_SAME',poolmap[d]==v)
   poolmap[d]=v
 for t,p in enumerate(da['pools']):
  if p['bound']:ck('HISTORICAL_REFERENCE_FULL_POOL',set(p['members'])==poolmap[da['calendar'][t]['period_id']]==set(p['expected_members'])and not p['unknown_candidates'])
 ma,M=datasets['monthly'];mi={p:i for i,p in enumerate(ma['native_axis'])};months={x['period_id'][:4]+'-'+x['period_id'][4:]:t for t,x in enumerate(ma['calendar'])};tab=cache[cfg['monthly_readset'][0]['path']];lower={};monthlysample=0
 for rr in tab.to_pylist():
  p='SHARADAR:'+str(rr['permaticker'])
  if p not in mi:continue
  i=mi[p];lower[p]=max(lower.get(p,0),rr['vendor_observed_month_count']);mo=rr['month']
  if mo not in months:continue
  t=months[mo];ck('MONTH_ENDPOINT_LOCATOR',int(M['ordinals'][i,t])==rr['endpoint_source_row_id']);v=rr['last_observed_closeadj'];valid=rr['last_price_is_calendar_final_session']and not rr['endpoint_field_issue_mask']&800 and v is not None and math.isfinite(v)and v>0
  ck('MONTH_PRICE_INDEX_EXACT',float(M['price_index'][i,t])==float(v)if valid else np.isnan(M['price_index'][i,t]));monthlysample+=1
 for p,v in lower.items():ck('OBSERVED_COUNT_NOT_IPO',int(M['observed_count_lower'][mi[p]])==v)
 vol=next(v for p,v in cache.items()if Path(p).name=='monthly_volume_inputs_REAL.parquet');volchecks=0
 for rr in vol.to_pylist():
  p='SHARADAR:'+str(rr['native_security_id']);i,t=mi[p],months[rr['month']];v=rr['volume'];valid=rr['status']=='VALID_STRICT_MONTH';ck('MONTH_VOLUME_EXACT',float(M['monthly_volume'][i,t])==float(v)if valid else np.isnan(M['monthly_volume'][i,t]));volchecks+=1
 target=next(v for p,v in cache.items()if Path(p).name=='decision_202012_20210104_eligible.parquet');ck('OUTPUT_QUALIFICATION2590',set(ma['native_axis'])=={'SHARADAR:'+str(p)for p in target['permaticker'].to_pylist()})
 commit('ACCEPTED_CACHE_SAMPLE_VALIDATED',daily_value_cells=npoints,monthly_points=monthlysample,volume_points=volchecks)
 # Status/meta checks over every key and recoverable dependency graph.
 phase='ALL_OUTPUTS';total=0;status_by_source={};all_keys=set();overlay=obj(C/'033_native_key_effective.json');daily033old=None;graph_summary={}
 for fr in ['daily','monthly']:
  axes,arr=datasets[fr];ids=set(axes['native_axis']);cal=axes['calendar'];pools=axes['pools'];schedule=next(iter(axes['schedule'].values()))
  for sid in cfg[fr+'_sources']:
   stem=sid.replace(':','_');raw=read(C/(fr+'_run1')/(stem+'.parquet'),'current_and_metadata');table=pq.read_table(pa.BufferReader(raw));schemas[sid]=str(table.schema);oldrows=table.to_pylist()
   if sid=='FORMULAIC101:033':
    daily033old=oldrows;rows=overlay['rows'];z=overlay
    ck('033_OVERLAY_NATIVE_ALL_UNCHANGED',len(rows)==2590 and all({k:r[k]for k in ['security_id','raw','exact_fraction','status','reasons','signal_available_at','latest_input_available_at']}=={k:o[k]for k in ['security_id','raw','exact_fraction','status','reasons','signal_available_at','latest_input_available_at']}for r,o in zip(rows,oldrows)))
   else:rows=oldrows;z=obj(C/(fr+'_run1')/(stem+'_trace.json'))
   sources[sid]=rows;nodes=z['trace_nodes'];memo={};visiting=set();nodeatom=0
   def dep_clock(root):
    ats=[]
    for f,records in root['leaf_ranges'].items():
     ck('EXACT_DECLARED_FIELDROLE',f in (['open','high','low','close','volume']if fr=='daily'else['price_index','monthly_volume']))
     for p,ranges in records:
      ck('LEAF_NATIVE_AXIS',p in ids)
      for lo,hi in ranges:
       ck('LEAF_CALENDAR_RANGE',type(lo)is int and type(hi)is int and 0<=lo<=hi<len(cal));ats.append(cal[hi]['input_ready_at'])
    for parent in root['parent_node_ids']:ats.append(nodeclock(parent))
    return max((a for a in ats if a is not None),default=None)
   def nodeclock(n):
    if n in memo:return memo[n]
    ck('DAG_NO_CYCLE',n not in visiting);ck('PARENT_EXISTS',n in nodes);visiting.add(n);nd=nodes[n];t=nd['index'];ck('NODE_REFERENCE_POOL',nd['qualified_reference_n']==len(pools[t]['members'])and pools[t]['bound']and set(pools[t]['members'])==set(pools[t]['expected_members']));a=dep_clock(nd['direct_dependencies']);a=max([x for x in [a,pools[t]['known_at']]if x is not None]);ck('NODE_CLOCK_EXACT',nd['latest_required_clock']==a);visiting.remove(n);memo[n]=a;return a
   for n in nodes:nodeclock(n)
   for r in rows:
    key=(sid,r['security_id'],r['period_id']);ck('UNIQUE_OUTPUT_KEY',key not in all_keys);all_keys.add(key);ck('OUTPUT_POOL_MEMBERSHIP',r['security_id']in schedule['output_ids']);ck('METADATA_ORIGIN_NATIVE',r['origin']=='REAL'and r['test_only']is False and r['native_security_id']==int(r['security_id'].split(':')[1]));ck('SOURCE_VERSION',r['source_id']==sid and r['source_version']==cfg['sources'][sid]['source_version']and r['project_version']==cfg['sources'][sid]['binding']['project_version']);ck('NO_FORWARD_LABEL_SCORE',r['score']is None and r['adoption_or_order']is False and r['actual_published_at']is None and r['actual_available_at']is None);ck('PERIOD_FREQUENCY',r['period_id']==schedule['period_id']and r['input_frequency']==fr and r['signal_available_at']==cfg['signal']);ck('STATE_TYPED_NULL',(r['status']=='VALID'and r['raw']is not None and math.isfinite(r['raw']))or(r['status']in ['NULL','HELD']and r['raw']is None));ck('HELD_REASONS',r['status']!='HELD'or bool(r['reasons']));root=r['dependency_trace_root'];root=json.loads(root)if isinstance(root,str)else root;at=dep_clock(root)
    ck('OUTPUT_CLOCK_EXACT',r['latest_input_available_at']==at);ck('NO_FUTURE',at is None or at<=cfg['signal']);ck('EXACT_EXECUTION_VERSION',r['execution_version']==('C47_REAL_NATIVE033_KEY_BOUNDARY_V1_1'if sid=='FORMULAIC101:033'else cfg['version']))
   ck('COMPLETE2590_SOURCE',len(rows)==2590 and {r['security_id']for r in rows}==set(schedule['output_ids']));status_by_source[sid]=dict(Counter(r['status']for r in rows));total+=len(rows);graph_summary[sid]=dict(nodes=len(nodes),clock_equal_nodes=len(memo),outputs=len(rows))
   commit('SOURCE_METADATA_DONE',source=sid,total_keys=total)
 ck('EXACT34_88060',set(sources)==set(cfg['source_ids'])and total==88060)
 # Independent literal Fraction calculations from prepared matrices, no production imports.
 phase='NUMERIC'
 def leaf(p,t,f):
  i=di[p];v=float(A[f][i,t]);valid=int(A['ordinals'][i,t])>=0 and not A['bad_clock'][i,t]and A['common_unit_ready'][i,t]==1 and not int(A['field_issue_mask'][i,t])&MASK[f]and math.isfinite(v)and(v>=0 if f=='volume'else v>0)
  return F.from_float(v)if valid else None
 def pool(t):return da['pools'][t]['members']
 rp={p:None if leaf(p,252,'open')is None or leaf(p,252,'close')is None else leaf(p,252,'open')/leaf(p,252,'close')for p in pool(252)};expected=rank(rp)
 for r in sources['FORMULAIC101:033']:ck('033_FULL_EXACT_RANK',r['exact_fraction']==str(expected[r['security_id']])and close(r['raw'],expected[r['security_id']]))
 # qcut order statistics reconstructed with rational edges; separate NumPy interpolation source profile crosscheck.
 def cut(vs,q):
  finite=sorted(v for v in vs if v is not None)
  if not finite:return [None]*len(vs)
  edges=[]
  for j in range(q+1):
   pos=F(j*(len(finite)-1),q);lo=pos.numerator//pos.denominator;g=pos-lo;e=F.from_float(finite[lo])*(1-g)+F.from_float(finite[min(lo+1,len(finite)-1)])*g
   if not edges or e!=edges[-1]:edges.append(e)
  return [None if v is None or len(edges)<2 else 1 if F.from_float(v)==edges[0]else bisect_left(edges,F.from_float(v))for v in vs]
 def mom(i,first,last):
  v=M['price_index'][i,first:last+1]
  return None if not np.all(np.isfinite(v))else float(F.from_float(float(v[-1]))/F.from_float(float(v[0]))-1)
 short=[mom(i,31,36)for i in range(2590)];long=[mom(i,0,24)for i in range(2590)];mean=[]
 for i in range(2590):
  vv=[F.from_float(float(v))for v in M['monthly_volume'][i,-6:]if math.isfinite(float(v))];mean.append(float(sum(vv)/len(vv))if len(vv)>=5 else None)
 qs5,ql5,qs10,qv3=cut(short,5),cut(long,5),cut(short,10),cut(mean,3)
 for sid in ['OSAP:2026.10:MomRev','OSAP:2026.10:MomVol']:
  for r in sources[sid]:
   i=mi[r['security_id']]
   if sid.endswith('MomRev'):v=1. if(qs5[i],ql5[i])==(5,1)else 0. if(qs5[i],ql5[i])==(1,5)else None
   else:v=float(qs10[i])if M['observed_count_lower'][i]>=24 and qv3[i]==3 and qs10[i]is not None else None
   ck('MONTHLY_FULL_INDEPENDENT_QCUT:'+sid,r['raw']==v)
 # All-target exact 020 multi price ranks; representative 003 rank/Pearson and 014 returnrank/Pearson.
 rank020=[]
 for f in ['high','close','low']:
  vals={}
  for p in pool(252):
   x,y=leaf(p,252,'open'),leaf(p,251,f);vals[p]=None if x is None or y is None else x-y
  rank020.append(rank(vals))
 for r in sources['FORMULAIC101:020']:
  v=[q.get(r['security_id'])for q in rank020];ck('020_FULL_EXACT_LITERAL',close(r['raw'],None if any(x is None for x in v)else-v[0]*v[1]*v[2]))
 ranks003={}
 for t in range(243,253):
  for f in ['open','volume']:ranks003[t,f]=rank({p:leaf(p,t,f)for p in pool(t)})
 def ret(p,t):
  x,y=leaf(p,t,'close'),leaf(p,t-1,'close');return None if x is None or y is None else x/y-1
 dr=rank({p:None if ret(p,252)is None or ret(p,249)is None else ret(p,252)-ret(p,249)for p in pool(252)})
 literal=[]
 for sid in ['FORMULAIC101:003','FORMULAIC101:014']:
  rr=sources[sid];sample=[r for r in rr if r['status']=='VALID'][:12]+[r for r in rr if r['status']=='NULL'][:4]
  for r in sample:
   p=r['security_id']
   if sid.endswith('003'):v=pearson([ranks003[t,'open'].get(p)for t in range(243,253)],[ranks003[t,'volume'].get(p)for t in range(243,253)]);v=None if v is None else-v
   else:
    rho=pearson([leaf(p,t,'open')for t in range(243,253)],[leaf(p,t,'volume')for t in range(243,253)]);v=None if rho is None or dr.get(p)is None else-float(dr[p])*rho
   ck('REP_LITERAL:'+sid,close(r['raw'],v));literal.append(dict(source=sid,security_id=p,expected=v,actual=r['raw'],state=r['status']))
 # Independent nested029 full historical pools for each intermediate ranking; sample final time-rank.
 inner={};outer={}
 for t in range(247,253):
  delta={p:None if leaf(p,t,'close')is None or leaf(p,t-5,'close')is None else leaf(p,t,'close')-leaf(p,t-5,'close')for p in pool(t)};a=rank(delta);b=rank({p:None if a[p]is None else-a[p]for p in pool(t)});inner[t]=rank(b)
 for t in range(248,253):
  vs={p:None if inner[t].get(p)is None or inner[t-1].get(p)is None else min(inner[t][p],inner[t-1][p])for p in pool(t)};outer[t]=rank(vs)if any(v is not None and v!=1 for v in vs.values())else{p:None for p in vs}
 rr=sources['FORMULAIC101:029'];sample=[r for r in rr if r['status']=='VALID'][:12]+[r for r in rr if r['status']=='NULL'][:4]
 for r in sample:
  p=r['security_id'];xs=[outer[t].get(p)for t in range(248,253)];rs=[ret(p,t)for t in range(242,247)];vs=[None if x is None else-x for x in rs];v=None
  if all(x is not None for x in xs+vs):v=min(xs)+F(2*sum(x<vs[-1]for x in vs)+sum(x==vs[-1]for x in vs)+1,10)
  ck('029_MULTILEVEL_LITERAL',close(r['raw'],v));literal.append(dict(source='FORMULAIC101:029',security_id=p,expected=None if v is None else str(v),actual=r['raw'],state=r['status']))
 commit('INDEPENDENT_REAL_QA_DONE',keys=total)
 (H/'literal_cases.json').write_text(json.dumps(literal,ensure_ascii=False,indent=2)+'\n');(H/'schema_metadata.json').write_text(json.dumps(schemas,ensure_ascii=False,indent=2)+'\n')
 result=dict(status='PASS_BOUNDED_INDEPENDENT_C47_REAL_QA',PID=os.getpid(),source_count=34,keys=total,status_by_source=status_by_source,checks=checks,graph_summary=graph_summary,read_bytes=cost,reads=ledger,RSS=rss(),seconds=time.monotonic()-start,original_source_bucket_reads=0,old_factor_answers_as_inputs=0,production_kernel_oracle_calls=0,representative_literal_cases=len(literal),not_proved=['all32 formulas allparameters','stricthistoricalPIT/authorCRSPequivalence','predictiveefficacy'],body_open_counter_issue='producer START0 stale; actual71/68 caches verified ledger, not sourcebucketreads')
 (H/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks),total,rss(),flush=True)
except BaseException as e:
 (H/'failure.json').write_text(json.dumps(dict(phase=phase,error=repr(e),PID=os.getpid(),seconds=time.monotonic()-start,RSS=rss(),read_bytes=cost,reads=ledger,checks=checks),ensure_ascii=False,indent=2)+'\n');raise

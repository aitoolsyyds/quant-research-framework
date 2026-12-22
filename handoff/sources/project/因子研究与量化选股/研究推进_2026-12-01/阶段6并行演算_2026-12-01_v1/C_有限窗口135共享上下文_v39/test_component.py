"""Actual135 artificial calls, selected independent literals and boundary checks."""
from pathlib import Path
import sys,os,json,time,resource,argparse,traceback,math
from fractions import Fraction as F
from copy import deepcopy
ap=argparse.ArgumentParser();ap.add_argument('--output-dir',required=True);args=ap.parse_args();OUT=Path(args.output_dir).resolve();OUT.mkdir(parents=True,exist_ok=False)
H=Path(__file__).resolve().parent;ROOT=H.parents[3];events=[]
def audit(event,argv):
 if event!='open':return
 p=argv[0]
 if not isinstance(p,(str,bytes)):return
 p=Path(os.fsdecode(p)).resolve();mode=argv[1];flags=argv[2];writing=isinstance(mode,str)and any(c in mode for c in'wa+')or isinstance(flags,int)and flags&(os.O_WRONLY|os.O_RDWR)
 if p.suffix.lower()in{'.parquet','.csv','.gz','.zip','.npz','.npy','.duckdb','.sqlite','.feather','.arrow'}and not p.is_relative_to(OUT):raise RuntimeError('FORBIDDEN_REAL_OR_CACHED_DATA_BODY:'+str(p))
 if writing and p.is_relative_to(ROOT)and not p.is_relative_to(OUT):raise RuntimeError('WRITE_OUTSIDE_ARTIFICIAL_RUN:'+str(p))
 if p.is_relative_to(ROOT)and not p.is_relative_to(ROOT/'.venv-qlib'):events.append({'path':str(p),'writing':bool(writing)})
sys.addaudithook(audit)
from component import calculate,request,ROUTES
from fixtures import fixture,cell
checks=[]
def check(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
def reject(n,fn):
 try:fn()
 except(ValueError,KeyError):check(n,True);return
 raise AssertionError('NOT_REJECTED:'+n)
def call(sid,x):return calculate(request(sid),x)
def target(z,p='ARTIFICIAL:A',period=None):return next(r for r in z['rows']if r['security_id']==p and(period is None or r['period_id']==period))
start=time.monotonic();pid=os.getpid();print(json.dumps({'stage':'START','PID':pid,'source_count':len(ROUTES),'origin':'ARTIFICIAL'}),flush=True)
try:
 x=fixture();outputs={}
 for i,sid in enumerate(ROUTES):
  outputs[sid]=call(sid,x)
  rows=outputs[sid]['rows'];comps=ROUTES[sid].get('outputs')or[sid]
  expected={(p,q['period_id'],c)for p in x['ids']for q in x['schedules']for c in comps};keys=[(r['security_id'],r['period_id'],r['component_id'])for r in rows]
  check('keys_components:'+sid,len(keys)==len(set(keys))and set(keys)==expected)
  check('only_artificial_raw:'+sid,all(r['origin']=='ARTIFICIAL'and not r['REAL_permission']and r['score']is None for r in rows))
  if(i+1)%25==0:print(json.dumps({'stage':'PROGRESS','completed':i+1}),flush=True)
 check('each135_has_actual_finite_default_output',all(any(r['status']=='VALID'for r in z['rows'])for z in outputs.values()))
 # Independent literal means/weights/extrema/endpoint formulas; no native/oracle reused.
 t=x['schedules'][-1]['index'];p=x['ids'][0];period=x['schedules'][-1]['period_id']
 close=lambda i:F.from_float(cell(x,p,i,'close')['value'])
 literals={'TALIB::SMA':sum(close(i)for i in range(t-29,t+1))/30,'TALIB::WMA':sum(k*close(t-30+k)for k in range(1,31))/465,'TALIB::MOM':close(t)-close(t-10),'TALIB::ROC':(close(t)/close(t-10)-1)*100,'QLIB::MA':sum(close(i)for i in range(t-4,t+1))/5/close(t),'QLIB::KMID':(close(t)-F.from_float(cell(x,p,t,'open')['value']))/F.from_float(cell(x,p,t,'open')['value']),'FORMULAIC101:101':(close(t)-F.from_float(cell(x,p,t,'open')['value']))/(F.from_float(cell(x,p,t,'high')['value'])-F.from_float(cell(x,p,t,'low')['value'])+F.from_float(.001))}
 for sid,a in literals.items():
  actual=target(outputs[sid],period=period)['raw'];check('independent_Fraction:'+sid,actual is not None and abs(actual-float(a))<=1e-12+1e-10*abs(float(a)))
 check('nominal_not_split_price',target(outputs['JKP153:prc'],period=period)['raw']==cell(x,p,t,'closeunadj')['value'])
 check('OSAP_log_nominal',abs(target(outputs['OSAP:2026.10:Price'],period=period)['raw']-math.log(cell(x,p,t,'closeunadj')['value']))<1e-14)
 check('nonconstant_SMA',len({r['raw']for r in outputs['TALIB::SMA']['rows']})>1)
 check('multioutput_ICHIMOKU',len(ROUTES['TALIB::ICHIMOKU']['outputs'])>1)
 # Role, type, unknown/missing and clock boundaries stay local to required leaves.
 y=deepcopy(x);y['origin']='REAL';reject('REAL',lambda:call('TALIB::SMA',y))
 q=request('TALIB::SMA');q['parameters']['optInTimePeriod']=31;reject('unregistered_parameter',lambda:calculate(q,x))
 # request dictionaries are copied at caller boundary; the binding cannot be mutated.
 y=deepcopy(x);cell(y,p,t,'close')['unit']='USD_millions';check('unknown_unit_held',target(call('TALIB::WMA',y),period=period)['status']=='HELD')
 check('irrelevant_close_unit_not_nominal',target(call('JKP153:prc',y),period=period)['status']=='VALID')
 y=deepcopy(x);cell(y,p,t,'close')['source_field']='stocks.closeadj';check('unapproved_field_substitution',target(call('TALIB::WMA',y),period=period)['status']=='HELD')
 y=deepcopy(x);cell(y,p,t,'close')['available_at']='2099-01-01T00:00:00Z';check('future_clock_local',target(call('TALIB::WMA',y),period=period)['status']=='HELD'and target(call('TALIB::WMA',y),p=x['ids'][1],period=period)['status']=='VALID')
 y=deepcopy(x);cell(y,p,t-3,'close')['state']='UNKNOWN';check('unknown_window_not_dropped',target(call('TALIB::WMA',y),period=period)['status']=='HELD')
 check('endpoint_only_ignores_nonrequired_interior',target(call('TALIB::MOM',y),period=period)['raw']==target(outputs['TALIB::MOM'],period=period)['raw'])
 y=deepcopy(x);c=cell(y,p,t-3,'close');c['state']='SOURCE_NULL';c['value']=None
 check('true_source_null_technical_NULL',target(call('TALIB::WMA',y),period=period)['status']=='NULL')
 check('Qlib_true_null_minobs1',target(call('QLIB::MA',y),period=period)['raw']is not None)
 y=deepcopy(x);y['rows'].append(deepcopy(y['rows'][0]));reject('duplicate_keys',lambda:call('TALIB::SMA',y))
 y=deepcopy(x);y['rows'][0]['fields']['forward_return']={};reject('future_field',lambda:call('TALIB::SMA',y))
 y=deepcopy(x);cell(y,p,t,'close')['value']=True;reject('bool_not_float64',lambda:call('TALIB::SMA',y))
 # Short input prefix is explicitly different from source-defined partial Qlib windows.
 y=deepcopy(x);y['schedules']=[{'period_id':x['calendar'][1]['date'][:7].replace('-',''),'index':1,'signal_at':x['calendar'][1]['ready_at'],'output_ids':x['ids']}]
 check('TA_short_prefix_NULL',all(r['status']=='NULL'for r in call('TALIB::WMA',y)['rows']))
 check('Qlib_partial_rank_not_compressed',all(r['raw']is not None for r in call('QLIB::RANK',y)['rows']))
 result={'status':'PASS_135_ARTIFICIAL_CALLABILITY_WITH_LITERAL_SUBSET_PENDING_CONTROLLER','PID':pid,'elapsed_seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'checks':checks,'check_count':len(checks),'sources':135,'routes_tested':135,'output_rows':sum(len(z['rows'])for z in outputs.values()),'per_source_status':{sid:{k:sum(r['status']==k for r in z['rows'])for k in['VALID','NULL','HELD']}for sid,z in outputs.items()},'private_or_real_or_old_value_trace_Beta_reads':0,'original_source_reads':0,'new_coverage':0,'effectiveness':0,'OS_body_extension_guard':'actual enabled for Parquet/CSV/ZIP/NPZ/etc; not a complete OS sandbox'}
 assert result['peak_RSS_bytes']<512*1024**2
 (OUT/'outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2)+'\n');(OUT/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(OUT/'file_audit.json').write_text(json.dumps(events,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in['checks','per_source_status']},ensure_ascii=False),flush=True)
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'partial_source_ids.json').write_text(json.dumps(list(locals().get('outputs',{})),ensure_ascii=False));print(traceback.format_exc(),flush=True);raise

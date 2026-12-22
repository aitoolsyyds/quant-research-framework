"""Independent adapter QA with newly generated synthetic data, no producer answers."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction as F
from copy import deepcopy
from collections import Counter
import json,hashlib,sys,os,calendar,importlib.util,time,resource,math,traceback,argparse,ast,re
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_有限窗口135共享上下文_v39'
ap=argparse.ArgumentParser();ap.add_argument('--output-dir',required=True);args=ap.parse_args();OUT=Path(args.output_dir).resolve();OUT.mkdir(parents=True,exist_ok=False)
checks=[];events=[];denied=[];beg=time.monotonic()
def check(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def audit(event,a):
 if event!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(os.fsdecode(a[0])).resolve();mode=a[1];flags=a[2];writing=isinstance(mode,str)and any(c in mode for c in'wa+')or isinstance(flags,int)and flags&(os.O_WRONLY|os.O_RDWR)
 if p.suffix.lower()in {'.parquet','.csv','.npz','.npy','.zip','.tar','.duckdb','.arrow','.feather'}:denied.append(str(p));raise RuntimeError('NO_PRIVATE_BODY')
 if writing and p.is_relative_to(N)and not p.is_relative_to(OUT):raise RuntimeError('NO_OTHER_WRITES')
 if p.is_relative_to(N):events.append(dict(path=str(p),writing=bool(writing)))
sys.addaudithook(audit)
manifest=pin(C/'delivery_manifest.json');check('controller_manifest_exact',manifest['sha256']=='f0689ccdc1058477a5a3ccce43d2553e1768c2e86834a121ec85517e31418268')
M=json.loads((C/'delivery_manifest.json').read_text());bound=[]
for r in M['files']:
 a=pin(Path(r['path']));check('producer_pin:'+Path(r['path']).relative_to(C).as_posix(),a['sha256']==r['sha256']and a['bytes']==r['bytes']);bound.append(a)
s=importlib.util.spec_from_file_location('_B23_C39_ONLY',C/'component.py');c=importlib.util.module_from_spec(s);sys.modules[s.name]=c;s.loader.exec_module(c)
# Different IDs, dates and nonconstant data; independent literal calendar generation.
def fixture(months=36):
 ids=['ARTIFICIAL:QA_NEW7','ARTIFICIAL:QA_NEW9'];cal=[];rows=[]
 for k in range(months):
  y,m=divmod(2011*12+k,12);m+=1
  days=[d for d in range(1,calendar.monthrange(y,m)[1]+1)if date(y,m,d).weekday()<5][:16]
  for d in days:cal.append(dict(date=f'{y:04d}-{m:02d}-{d:02d}',close_at=f'{y:04d}-{m:02d}-{d:02d}T20:00:00Z'))
 for i,z in enumerate(cal):z['ready_at']=cal[i+1]['close_at']if i+1<len(cal)else(datetime.fromisoformat(z['close_at'].replace('Z','+00:00'))+timedelta(days=1)).isoformat()
 for j,p in enumerate(ids):
  for i,z in enumerate(cal):
   center=77+j*19+i*.16+((i*(j+5))%23)/8;op=center+((i+j)%5-2)/4;cl=center+((i*3+j)%11-5)/8
   vals=dict(open=op,close=cl,high=max(op,cl)+2,low=min(op,cl)-1.25,volume=1700+5*i+j*240+(i%17)*850,closeadj=cl*1.0625,closeunadj=cl*1.25)
   rows.append(dict(security_id=p,index=i,observed=True,fields={f:dict(value=float(v),state='VALID',source_field='stocks.'+f,unit=c.UNITS[f],available_at=z['ready_at'],locator=f'ARTIFICIAL:QA:{p}:{i}:{f}')for f,v in vals.items()}))
 ends=[len(cal)-17,len(cal)-1];return dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_B23_NEW_SNAPSHOT',calendar_id='ARTIFICIAL_B23_16_LOGICAL_NOT_EXCHANGE',ids=ids,calendar=cal,rows=rows,schedules=[dict(period_id=cal[i]['date'][:7].replace('-',''),index=i,signal_at=(datetime.fromisoformat(cal[i]['ready_at'].replace('Z','+00:00'))+timedelta(seconds=7)).isoformat(),output_ids=ids[:])for i in ends])
def field(d,p,t,f):return next(r for r in d['rows']if r['security_id']==p and r['index']==t)['fields'][f]
def call(sid,d):return c.calculate(c.request(sid),d)
def row(z,p,period):return next(r for r in z['rows']if r['security_id']==p and r['period_id']==period)
def reject(n,fn):
 try:fn()
 except(ValueError,KeyError):checks.append(n);return
 raise AssertionError('NO_REJECTION:'+n)
try:
 d=fixture();allout={};selections={}
 a21=json.loads((N/'A_统一引擎全范围接口审查_v21/batch_source_ids.json').read_text());(OUT/'A21_batch_shape.json').write_text(json.dumps(dict(type=type(a21).__name__,keys=list(a21)if isinstance(a21,dict)else None))+'\n')
 # Source membership is compared to original selected metadata, and exact per-route identity retained.
 check('135unique_exact_selected_routes',len(c.ROUTES)==135 and set(c.SPEC['source_ids'])==set(c.ROUTES))
 for sid,route in c.ROUTES.items():
  out=call(sid,d);allout[sid]=out;comps=route.get('outputs')or[sid]
  expected={(sid,p,q['period_id'],comp)for p in d['ids']for q in d['schedules']for comp in comps};keys=[(r['source_id'],r['security_id'],r['period_id'],r['component_id'])for r in out['rows']]
  check('exact_multikey:'+sid,len(keys)==len(set(keys))and set(keys)==expected)
  check('typed_clock_binding:'+sid,all(r['route_id']==route['route_id']and r['source_version']==route['_source_version']and r['project_version']==route['project_version']and r['parameters']==route['parameters']and r['score']is None and r['origin']=='ARTIFICIAL'and not r['REAL_permission']and(r['raw']is None or type(r['raw'])in[int,float])and(r['raw']is None)==(r['status']!='VALID')and(r['latest_input_available_at']is None or c.CLOCK(r['latest_input_available_at'])<=c.CLOCK(r['signal_available_at']))for r in out['rows']))
  selections[sid]=dict(route_id=route['route_id'],parameters=route['parameters'],variant_key=route.get('variant_key'),outputs=comps,finite=sum(r['status']=='VALID'for r in out['rows']))
 p=d['ids'][0];t=d['schedules'][-1]['index'];period=d['schedules'][-1]['period_id'];close=lambda i:F.from_float(field(d,p,i,'close')['value'])
 literals={'TALIB::SMA':sum(close(i)for i in range(t-29,t+1))/30,'TALIB::WMA':sum(k*close(t-30+k)for k in range(1,31))/465,'TALIB::MOM':close(t)-close(t-10),'TALIB::ROC':(close(t)/close(t-10)-1)*100,'QLIB::MA':sum(close(i)for i in range(t-4,t+1))/5/close(t),'QLIB::KMID':(close(t)-F.from_float(field(d,p,t,'open')['value']))/F.from_float(field(d,p,t,'open')['value'])}
 literal_results=[]
 for sid,v in literals.items():
  raw=row(allout[sid],p,period)['raw'];check('independent_literal:'+sid,raw is not None and abs(raw-float(v))<=1e-12+abs(float(v))*1e-10);literal_results.append(dict(source_id=sid,expected_fraction=str(v),actual=raw))
 check('nominal_price_roles',row(allout['JKP153:prc'],p,period)['raw']==field(d,p,t,'closeunadj')['value']and abs(row(allout['OSAP:2026.10:Price'],p,period)['raw']-math.log(field(d,p,t,'closeunadj')['value']))<1e-14)
 # Handwritten actual leaf sets/offsets for nested non-window operators, separate from qdeps parser.
 dep_cases=[('Log($volume/Ref($volume,1)+1)',{'volume':{t,t-1}}),('Greater($close-$open,0)',{'open':{t},'close':{t}}),('Corr($close/Ref($close,1),Log($volume/Ref($volume,1)+1),5)',{'close':set(range(t-5,t+1)),'volume':set(range(t-5,t+1))}),('($close-Min($low,5))/(Max($high,5)-Min($low,5)+1e-12)',{'close':{t},'low':set(range(t-4,t+1)),'high':set(range(t-4,t+1))})]
 for formula,expected in dep_cases:check('independent_leafset:'+formula,c.qdeps(formula,t)==expected)
 # Actual window-sensitive negative probes for true leaves. Irrelevant leaves remain independent.
 for sid,f in [('QLIB::CORD','volume'),('QLIB::RSV','low'),('QLIB::VMA','volume')]:
  z=deepcopy(d);field(z,p,t,f)['state']='UNKNOWN';check('true_leaf_UNKNOWN_HELD:'+sid,row(call(sid,z),p,period)['status']=='HELD')
 z=deepcopy(d);field(z,p,t,'low')['state']='UNKNOWN';check('CORD_irrelevant_low_not_globalAND',row(call('QLIB::CORD',z),p,period)['raw']==row(allout['QLIB::CORD'],p,period)['raw'])
 # Two distinct signal instants on one identical window, both orders. Delayed dependency must use outer clock.
 z=deepcopy(d);q=deepcopy(z['schedules'][-1]);z['schedules']=[q];early=q['signal_at'];late=(c.CLOCK(early)+timedelta(hours=2)).isoformat();mid=(c.CLOCK(early)+timedelta(hours=1)).isoformat();field(z,p,t,'close')['available_at']=mid
 sid=next(s for s,r in c.ROUTES.items()if r['kind']=='technical_bulk'and 'A_多字段48技术组件_v7'in r['group']and 'close'in(r.get('source_entry')or{}).get('fields',[]))
 earlydto=deepcopy(z);latedto=deepcopy(z);latedto['schedules'][0]['signal_at']=late
 first=call(sid,earlydto);second=call(sid,latedto);third=call(sid,earlydto);fourth=call(sid,latedto)
 check('v7_outerclock_early_HELD',row(first,p,period)['status']=='HELD');check('v7_later_clock_recovers',row(second,p,period)['status']=='VALID');check('v7_signal_call_order_no_cache_leak',first==third and second==fourth)
 # all rows of outputs must carry requested clock even pure v7 consumer formerly fixed date.
 check('v7_each_output_signal_binding',all(r['signal_available_at']==early for r in first['rows'])and all(r['signal_available_at']==late for r in second['rows']))
 # ReturnSkew on exactly12 vs16 observations in the final month, preserving original 15-slot rule.
 check('ReturnSkew16_positive',row(allout['OSAP:2026.10:ReturnSkew'],p,period)['status']=='VALID')
 short=deepcopy(d);start=t-15;shortend=t-4;short['schedules']=[dict(q,index=shortend,signal_at=short['calendar'][shortend]['ready_at'])];sk=call('OSAP:2026.10:ReturnSkew',short)
 check('ReturnSkew12_NULL_not_relaxed',all(r['status']=='NULL'for r in sk['rows']))
 # Independent population skew literal on16 ratio returns.
 rs=[F.from_float(field(d,p,i,'closeadj')['value'])/F.from_float(field(d,p,i-1,'closeadj')['value'])-1 for i in range(start,t+1)];mean=sum(rs)/len(rs);m2=sum((v-mean)**2 for v in rs)/len(rs);m3=sum((v-mean)**3 for v in rs)/len(rs);skexp=float(m3)/(float(m2)**1.5)
 check('ReturnSkew16_literal',abs(row(allout['OSAP:2026.10:ReturnSkew'],p,period)['raw']-skexp)<=1e-12+abs(skexp)*1e-10)
 bad=c.request('TALIB::SMA');bad['parameters']={'unregistered':1};reject('unregistered_route_no_fallback',lambda:c.calculate(bad,d))
 z=deepcopy(d);z['origin']='REAL';reject('REAL_not_supported',lambda:call('TALIB::SMA',z))
 z=deepcopy(d);field(z,p,t-3,'close')['state']='UNKNOWN';check('MOM_endpoint_irrelevant_gap',row(call('TALIB::MOM',z),p,period)['raw']==row(allout['TALIB::MOM'],p,period)['raw']);check('SMA_required_gap_HELD',row(call('TALIB::SMA',z),p,period)['status']=='HELD')
 after=[]
 for r in bound:
  aa=pin(Path(r['path']));assert aa==r;after.append(aa)
 result=dict(status='INDEPENDENT_QA_PASS_SELECTED135_ARTIFICIAL_ADAPTER_ONLY',PID=os.getpid(),exit_code=0,checks=checks,source_count=135,routes=135,not_all548routes=True,outputs=sum(len(z['rows'])for z in allout.values()),source_finite_count=sum(any(r['status']=='VALID'for r in z['rows'])for z in allout.values()),states=dict(Counter(r['status']for z in allout.values()for r in z['rows'])),input_rows=len(d['rows']),seconds=time.monotonic()-beg,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_private_opens=denied,producer_before_after_equal=True,literal_cases=literal_results,v7_test_source=sid,new_math_count=0,effects=0)
 (OUT/'outputs_ARTIFICIAL.json').write_text(json.dumps(allout,ensure_ascii=False,separators=(',',':'))+'\n');(OUT/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(OUT/'source_route_checks.json').write_text(json.dumps(selections,ensure_ascii=False,indent=2)+'\n');(OUT/'input_bindings_before_after.json').write_text(json.dumps(dict(before=bound,after=after),ensure_ascii=False,indent=2)+'\n');(OUT/'open_audit.json').write_text(json.dumps(events,ensure_ascii=False,separators=(',',':'))+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ['checks','literal_cases']},ensure_ascii=False))
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'checks_completed.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise

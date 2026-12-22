from pathlib import Path
import sys,os,json,hashlib,importlib.util,traceback,time,resource,types,ast,calendar
from datetime import date,timedelta
from dataclasses import asdict
from fractions import Fraction as F
from copy import deepcopy
from collections import Counter
from fixture import fixture,cell
H=Path(__file__).resolve().parent; N=H.parent; B=N/'B_有限窗口135统一接入_v27'; start=time.monotonic(); checks=[]; events=[]; rejects=[]
def canon(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False,default=str)
def sha(b):return hashlib.sha256(b).hexdigest()
def put(name,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n').encode();(H/name).write_bytes(b);return dict(path=str(H/name),bytes=len(b),sha256=sha(b))
def check(n,x):
 if not x:raise AssertionError(n)
 checks.append(n)
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha(b))
def module(name,p):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
# Observation only: no new user-built tool blocking policy.
def audit(e,a):
 if e=='open' and isinstance(a[0],(str,bytes)):
  p=Path(os.fsdecode(a[0])).resolve()
  if p.is_relative_to(N):events.append(dict(path=str(p),mode=str(a[1]),flags=a[2]))
sys.addaudithook(audit)
def reject(n,fn):
 try:fn()
 except (ValueError,KeyError,TypeError) as e:rejects.append(dict(check=n,type=type(e).__name__,message=str(e)));checks.append(n);return
 raise AssertionError('NOT_REJECTED:'+n)
try:
 check('manifest_pin',ref(B/'delivery_manifest.json')['sha256']=='57c9ca944b45076964d05b60a00c096c9580990dc6d035028625914d2cc5fe6f')
 check('api_pin',ref(B/'api.py')['sha256']=='63940fa5c0b08c64c63b169d8c7bacb38db75333c93e43c52d443aeb1c3b784d')
 api=module('_C42_B27',B/'api.py'); R=api.Registry(); dto=fixture(); header=dict(origin='ARTIFICIAL',input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute');calls=[R.request(s) for s in R.data['records']]
 put('new_artificial_input.json',dto);put('exact_calls.json',calls);before=canon(dto);beforecalls=canon(calls);loads=[];paths=sys.path[:];aliases={k:sys.modules.get(k) for k in api.ALIASES}
 def run(q,packet):return api.calculate_supplied(q,lane='FINITE135',context_headers=header,load_payload=lambda:packet)
 rows,receipt=api.calculate_supplied(calls,lane='FINITE135',context_headers=header,load_payload=lambda:(loads.append(1) or dto))
 out=[asdict(x) for x in rows];put('feature_rows.json',out);put('interface_receipt.json',receipt)
 expected={(s,p,q['period_id'],c) for s,r in R.data['records'].items() for p in dto['ids'] for q in dto['schedules'] for c in r['components']}
 check('135_sources',len({x.source_id for x in rows})==135)
 check('624_unique_complete_keys',len(rows)==len(expected)==624 and expected=={(x.source_id,x.security_id,x.period_id,x.component_id) for x in rows})
 check('one_loader',loads==[1]);check('dto_and_calls_unchanged',canon(dto)==before and canon(calls)==beforecalls)
 check('all_sources_have_finite',all(any(x.source_id==s and x.value_status=='FINITE' for x in rows) for s in R.data['records']))
 check('declared_kinds_all624',all(x.value_kind==R.data['records'][x.source_id]['component_kinds'][x.component_id] for x in rows))
 check('no_scores_all624',all(x.direction is None for x in rows))
 check('aliases_paths_restored',sys.path==paths and all(sys.modules.get(k) is v for k,v in aliases.items()))
 # Mapping comparisons establish transport only, not a second mathematical oracle.
 for x in rows:
  req=R.data['records'][x.source_id]['component_request']; rr=next(z for z in receipt['component_diagnostics'][x.source_id]['rows'] if z['security_id']==x.security_id and z['period_id']==x.period_id and z['component_id']==x.component_id)
  check('transport:'+':'.join([x.source_id,x.security_id,x.period_id,x.component_id]),x.raw_value==rr['raw'] and x.value_status=={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[rr['status']] and rr['route_id']==req['route_id'] and rr['parameters']==req['parameters'] and x.parameter_hash==sha(canon(req['parameters']).encode()) and x.project_definition_version==req['project_version'] and x.signal_available_at==rr['signal_available_at'])
 # Independent direct Fraction answers; input binary64 values are represented exactly.
 literals=[]
 def literal(sid,fun):
  check('literal_source_exists:'+sid,sid in R.data['records']); count_before=len(literals)
  for x in rows:
   if x.source_id!=sid:continue
   q=next(z for z in dto['schedules'] if z['period_id']==x.period_id); ans=fun(x.security_id,q['index']); v=float(ans)
   check('literal:'+sid+':'+x.security_id+':'+x.period_id,x.value_status=='FINITE' and abs(x.raw_value-v)<=1e-12+1e-10*abs(v));literals.append(dict(source_id=sid,security_id=x.security_id,period_id=x.period_id,expected_fraction=str(ans),actual=x.raw_value))
  check('literal_nonzero_comparisons:'+sid,len(literals)>count_before)
 def val(s,t,f='close'):return F(cell(dto,s,t,f)['value'])
 ns=int(R.data['records']['TALIB::SMA']['component_request']['parameters']['optInTimePeriod']); nw=int(R.data['records']['TALIB::WMA']['component_request']['parameters']['optInTimePeriod']); nm=int(R.data['records']['TALIB::MOM']['component_request']['parameters']['timeperiod']); nr=int(R.data['records']['TALIB::ROC']['component_request']['parameters']['timeperiod']); nq=int(R.data['records']['QLIB::MA']['component_request']['parameters']['parameter'])
 literal('TALIB::SMA',lambda s,t:sum((val(s,i) for i in range(t-ns+1,t+1)),F())/ns)
 literal('TALIB::WMA',lambda s,t:sum((val(s,t-nw+1+i)*(i+1) for i in range(nw)),F())/(nw*(nw+1)//2))
 literal('TALIB::MOM',lambda s,t:val(s,t)-val(s,t-nm))
 literal('TALIB::ROC',lambda s,t:100*(val(s,t)/val(s,t-nr)-1))
 literal('QLIB::MA',lambda s,t:sum((val(s,i) for i in range(t-nq+1,t+1)),F())/nq/val(s,t))
 # Exact source IDs are explicitly checked rather than guessed by a prefix fallback.
 for sid in ['QLIB::KMID','FORMULAIC101:101']:
  check('exact_literal_registered:'+sid,sid in R.data['records'])
  if True:
   literal(sid,(lambda s,t:(val(s,t)-val(s,t,'open'))/val(s,t,'open')) if sid.endswith('KMID') else (lambda s,t:(val(s,t)-val(s,t,'open'))/(val(s,t,'high')-val(s,t,'low')+F(.001))))
 put('literal_answers.json',literals)
 denied=[]
 def badcall(q):return api.calculate_supplied([q],lane='FINITE135',context_headers=header,load_payload=lambda:denied.append(1))
 for field,v in [('origin','REAL'),('roles',[]),('purpose','IC'),('input_frequency','weekly')]:
  q=deepcopy(calls[0]);q[field]=v;reject('metadata_'+field,lambda q=q:badcall(q))
 for field,v in [('source_version','UNKNOWN'),('project_version','UNKNOWN'),('route_id','UNKNOWN'),('variant_key','UNKNOWN'),('parameters',{'unapproved':1})]:
  q=deepcopy(calls[0]);q['component_request'][field]=v;reject('contract_'+field,lambda q=q:badcall(q))
 reject('unknown_source',lambda:R.request('NOT_A_SOURCE'))
 reject('duplicate_calls',lambda:api.calculate_supplied([calls[0],calls[0]],lane='FINITE135',context_headers=header,load_payload=lambda:denied.append(1)))
 reject('unknown_lane',lambda:api.calculate_supplied([calls[0]],lane='UNKNOWN',load_payload=lambda:denied.append(1)))
 badh=dict(header,input_frequency='monthly');reject('wrong_frequency_header',lambda:api.calculate_supplied([calls[0]],lane='FINITE135',context_headers=badh,load_payload=lambda:denied.append(1)))
 check('preload_rejections_zero_callback',not denied)
 bad=deepcopy(dto);bad['origin']='REAL';reject('REAL_tag_on_artificial_body',lambda:run([calls[0]],bad))
 # Three integer outputs must retain declaration for all states; never coerce NULL to 0.
 selected=[R.request(s) for s in ['TALIB::FRACTAL','TALIB::SQZMOM']]; kinds=[]
 for state in ['short','unknown','constant']:
  d=deepcopy(dto)
  if state=='short':d['schedules']=[dict(d['schedules'][0],index=1,period_id=d['calendar'][1]['date'][:7].replace('-',''),signal_at=d['calendar'][1]['ready_at'])]
  elif state=='unknown':cell(d,d['ids'][0],719,'high')['state']='UNKNOWN'
  else:
   for r in d['rows']:
    for f in ['open','high','low','close']:r['fields'][f]['value']=100.
  rr,_=run(selected,d)
  for x in rr:
   if x.component_id in ['outSwingHigh','outSwingLow','outSqueeze']:
    check('integer_'+state+':'+x.component_id+':'+x.security_id+':'+x.period_id,x.value_kind=='integer' and (x.raw_value is None or type(x.raw_value) is int))
    if state=='constant':check('zero_'+x.component_id+':'+x.security_id+':'+x.period_id,x.raw_value==0)
   if state=='short':check('short_NULL:'+x.component_id+':'+x.security_id,x.value_status=='SOURCE_NULL' and x.raw_value is None)
   if state=='unknown' and x.security_id==d['ids'][0] and x.period_id==d['schedules'][-1]['period_id']:check('unknown_HELD:'+x.component_id,x.value_status=='HELD' and x.raw_value is None)
  kinds += [dict(scenario=state,row=asdict(x)) for x in rr]
 put('integer_branches.json',kinds)
 sma=[R.request('TALIB::SMA')]; baseline=[asdict(x) for x in run(sma,dto)[0]];boundary=[]
 for name,f,prop,value,want in [('unit','close','unit','UNKNOWN','HELD'),('quality','close','state','UNKNOWN','HELD'),('source_null','close','state','SOURCE_NULL','SOURCE_NULL'),('future_clock','close','available_at','2099-01-01T00:00:00Z','HELD')]:
  d=deepcopy(dto);c=cell(d,d['ids'][0],719,f);c[prop]=value
  if name=='source_null':c['value']=None
  rr,_=run(sma,d);target=next(x for x in rr if x.security_id==d['ids'][0] and x.period_id==d['schedules'][-1]['period_id'])
  check('local_'+name,target.value_status==want and target.raw_value is None)
  other=[x for x in rr if x.security_id!=d['ids'][0]]
  semantic=lambda z:{k:v for k,v in z.items() if k!='input_manifest_hash'}
  check('other_security_semantics_unchanged_'+name,all(semantic(asdict(x))==semantic(next(z for z in baseline if z['security_id']==x.security_id and z['period_id']==x.period_id)) for x in other))
  check('whole_packet_hash_changes_'+name,all(x.input_manifest_hash!=next(z for z in baseline if z['security_id']==x.security_id and z['period_id']==x.period_id)['input_manifest_hash'] for x in other))
  boundary.append(dict(name=name,row=asdict(target)))
 put('body_boundaries.json',boundary)
 old={k:sys.modules.get(k) for k in api.ALIASES};sentinels={k:types.ModuleType(k) for k in api.ALIASES}
 try:
  sys.modules.update(sentinels);run(sma,dto);check('success_sentinels_restore',all(sys.modules.get(k) is v for k,v in sentinels.items()) and sys.path==paths)
  def fail():raise ValueError('C42_INTENTIONAL_CALLBACK_FAILURE')
  reject('callback_failure_propagates',lambda:api.calculate_supplied(sma,lane='FINITE135',context_headers=header,load_payload=fail))
  check('exception_sentinels_restore',all(sys.modules.get(k) is v for k,v in sentinels.items()) and sys.path==paths)
 finally:
  for k,v in old.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v
 # Legacy249: only one CS formula / two fiscal representatives, fresh synthetic data.
 with api.isolated():
  sys.path.insert(0,str(N/'C_横截面34共享上下文_v36'))
  cmod=api.module('_C42_CS_SOURCE_FACTORY',ref(N/'C_横截面34共享上下文_v36/artificial_fixtures.py'))
  cs=cmod.fixture(nids=4,nperiods=12)
 # Generator produces new in-memory ARTIFICIAL rows; replace required values with literal ratios.
 for r in cs['rows']:
  j=cs['ids'].index(r['security_id']);r['fields']['close']['value']=10.;r['fields']['open']['value']=[20.,20.,40.,50.][j]
 q=api.Registry39().request('FORMULAIC101:033');cr,_=api.calculate_supplied([q],lane='CS_RF39',context_headers={'CS_DAILY':dict(origin='ARTIFICIAL',frequency='daily')},load_payload=lambda:{'CS_DAILY':cs})
 check('old_CS_8_keys',len(cr)==8)
 for x in cr:check('old_CS_literal:'+x.security_id+':'+x.period_id,x.raw_value==[.375,.375,.75,1.][cs['ids'].index(x.security_id)])
 # Extract only the public synthetic fixture function, not any old test execution/output.
 with api.isolated():
  m=api.base().base().patched21();reg=m.Registry();core=m.module('_C42_FISCAL_CORE',reg.data['groups']['FISCAL155']['entry'])
  src=(N/'D_财报155上下文缺失与合并修复_v31/test_fiscal.py').read_text();tree=ast.parse(src);fun=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='fixture');env=dict(SPEC=core.SPEC,date=date,timedelta=timedelta,calendar=calendar,mlabel=core.mlabel)
  exec(compile(ast.Module(body=[fun],type_ignores=[]),'<C42_PUBLIC_SYNTHETIC_FACTORY>','exec'),env);facts,meta=env['fixture']()
 for ident in meta['identities'].values():ident['entity_scope']='ISSUER'
 meta['accounting_basis']=dict(m.ACCOUNTING);meta['report_range']=['2009-01-01','2020-12-31'];meta['field_units']={f:dict(m.UNIT) for f in meta['field_units']}
 for fact in facts:fact['quality'].pop('cashneq',None)
 fc=[]
 for s in ['JKP153:cash_at','OSAP:2026.10:GPlag']:
  r=reg.data['records'][s];fc.append(reg.call(s,request_id='C42:'+s,security_id=next(iter(meta['identities'])),period_id='202012',signal_at='2021-01-04T21:00:00Z',**{k:r[k] for k in ['source_version','project_version','input_basis','parameters','roles']}))
 fr,_=api.calculate_supplied(fc,lane='MONTH_FISCAL210',context_meta=dict(version=m.VERSION,origin='ARTIFICIAL',fiscal=meta),load_payload=lambda:dict(monthly_rows=[],high52_rows=[],fiscal_facts=facts))
 check('old_fiscal_local_quality',[x.value_status for x in fr]==['HELD','FINITE']);put('old249_representatives.json',[asdict(x) for x in cr+fr])
 check('finite_before_after_legacy',baseline==[asdict(x) for x in run(sma,dto)[0]])
 check('final_module_paths_restored',sys.path==paths and all(sys.modules.get(k) is v for k,v in aliases.items()))
 check('end_api_pin',ref(B/'api.py')['sha256']=='63940fa5c0b08c64c63b169d8c7bacb38db75333c93e43c52d443aeb1c3b784d')
 # Record shallow request aliasing independently, without mutating any baseline calls.
 tmp=api.Registry();sid=next(iter(tmp.data['records']));req=tmp.request(sid);req['component_request']['parameters']['C42_probe']=1
 alias_issue='C42_probe' in tmp.request(sid)['component_request']['parameters']
 put('observations.json',dict(registry_request_nested_aliasing=alias_issue,impact='Same Registry request objects share nested mutable contract; fresh Registry inside calculate still rejects modified calls. No unauthorized numeric execution observed.',remedy='Return deepcopy for caller isolation in a future version; frozen B27 unchanged.'))
 result=dict(status='PASS_ARTIFICIAL_API_WITH_REGISTRY_ALIAS_OBSERVATION',PID=os.getpid(),exit_code=0,sources=135,outputs=len(rows),states=dict(Counter(x.value_status for x in rows)),kinds=dict(Counter(x.value_kind for x in rows)),checks=len(checks),literal_comparisons=len(literals),old249_targeted_rows=len(cr)+len(fr),old249_full_replay=False,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_paid_oldvalue_trace_Beta_reads=0,math_count_added=0,effects=0,registry_request_aliasing=alias_issue)
 put('checks.json',checks);put('rejections.json',rejects);put('result.json',result);put('open_audit.json',events);print(json.dumps(result,ensure_ascii=False),flush=True)
except BaseException:
 put('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc(),checks_completed=checks,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));put('open_audit_failure.json',events);raise

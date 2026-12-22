from pathlib import Path
from dataclasses import asdict
from copy import deepcopy
from collections import Counter
import json,sys,os,types,time,resource,traceback
import api
H=Path(__file__).resolve().parent;N=H.parent;OUT=H/'artificial_run1';OUT.mkdir(exist_ok=False);checks=[];events=[];start=time.monotonic()
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=__import__('hashlib').sha256(b).hexdigest())
def check(n,x):
 assert x,n;checks.append(n)
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(os.fsdecode(a[0])).resolve();w=isinstance(a[1],str)and any(z in a[1]for z in'wa+')or isinstance(a[2],int)and a[2]&3
 if p.is_relative_to(N)and p.suffix in['.parquet','.csv','.zip','.npz','.npy','.arrow','.duckdb']:raise RuntimeError('PRIVATE_DATA_FORBIDDEN')
 if w and p.is_relative_to(N)and not p.is_relative_to(OUT):raise RuntimeError('OUTSIDE_OWN_RUN')
 if p.is_relative_to(N):events.append(dict(path=str(p),writing=bool(w)))
sys.addaudithook(audit)
def reject(n,fn):
 try:fn()
 except(ValueError,KeyError,TypeError):checks.append(n);return
 raise AssertionError('NOT_REJECTED:'+n)
try:
 R=api.Registry()
 with api.isolated():fx=api.module('_B27_PUBLIC_FIXTURE',ref(N/'C_有限窗口135共享上下文_v39/fixtures.py'));dto=fx.fixture(nmonths=36)
 header=dict(origin='ARTIFICIAL',input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute');calls=[R.request(s)for s in R.data['records']];loads=[];aliases={k:sys.modules.get(k)for k in api.ALIASES};paths=sys.path[:]
 rows,receipt=api.calculate_supplied(calls,lane='FINITE135',context_headers=header,load_payload=lambda:(loads.append(1)or dto));check('135_actual_source_calls',len({x.source_id for x in rows})==135);check('one_shared_loader',loads==[1]);check('exact624_keys',len(rows)==receipt['expected_keys']==receipt['actual_keys']==624);expected={(s,p,q['period_id'],c)for s,r in R.data['records'].items()for p in dto['ids']for q in dto['schedules']for c in r['components']};check('complete_component_id_keyset',len(expected)==len(rows)and expected=={(x.source_id,x.security_id,x.period_id,x.component_id)for x in rows})
 check('all135_have_finite',all(any(x.source_id==s and x.value_status=='FINITE'for x in rows)for s in R.data['records']));check('all_declared_kinds',all(x.value_kind==R.data['records'][x.source_id]['component_kinds'][x.component_id]for x in rows));check('canonical_month_str_version',all(x.period_convention=='YYYYMM'and type(x.original_definition_version)is str for x in rows));check('no_scores',all(x.direction is None for x in rows));check('all_aliases_and_path_restored',sys.path==paths and all(sys.modules.get(k)is v for k,v in aliases.items()))
 denied=[]
 for field,value in [('origin','REAL'),('roles',[]),('purpose','IC'),('input_frequency','weekly')]:
  q=deepcopy(calls[0]);q[field]=value;reject('wrong_'+field+'_zero_loader',lambda q=q:api.calculate_supplied([q],lane='FINITE135',context_headers=header,load_payload=lambda:denied.append(1)))
 q=deepcopy(calls[0]);q['component_request']['parameters']={'wrong':1};reject('unregistered_parameters_zero_loader',lambda:api.calculate_supplied([q],lane='FINITE135',context_headers=header,load_payload=lambda:denied.append(1)));check('bad_metadata_never_load',denied==[])
 # NULL/HELD/zero retain the declaration of each integer component in final FeatureRow.
 selected=[R.request(s)for s in ['TALIB::FRACTAL','TALIB::SQZMOM']];t=dto['schedules'][-1]['index'];sid=dto['ids'][0]
 for state in ['short_NULL','UNKNOWN_HELD','constant_zero']:
  packet=deepcopy(dto)
  if state=='short_NULL':packet['schedules']=[dict(packet['schedules'][0],index=1,period_id=packet['calendar'][1]['date'][:7].replace('-',''),signal_at=packet['calendar'][1]['ready_at'])]
  elif state=='UNKNOWN_HELD':
   for r in packet['rows']:
    if r['security_id']==sid and r['index']==t:r['fields']['high']['state']='UNKNOWN'
  else:
   for r in packet['rows']:
    for f,v in [('high',102.),('low',98.),('close',100.)]:r['fields'][f]['value']=v
  rr,_=api.calculate_supplied(selected,lane='FINITE135',context_headers=header,load_payload=lambda:packet)
  check('integer_kind_all_states:'+state,all(x.value_kind=='integer'for x in rr if x.component_id in ['outSwingHigh','outSwingLow','outSqueeze']))
  if state=='short_NULL':check('NULL_not_zero',all(x.raw_value is None and x.value_status=='SOURCE_NULL'for x in rr))
  if state=='UNKNOWN_HELD':check('HELD_no_fake_zero',all(x.value_status=='HELD'and x.raw_value is None for x in rr if x.security_id==sid and x.period_id==dto['schedules'][-1]['period_id']))
  if state=='constant_zero':check('finite_integer_zero',all(x.raw_value==0 and type(x.raw_value)is int for x in rr if x.source_id=='TALIB::FRACTAL'))
 # Poison generic aliases deliberately. Limited module instances must not use or mutate them.
 previous={k:sys.modules.get(k)for k in api.ALIASES};sentinels={k:types.ModuleType(k)for k in api.ALIASES}
 try:
  for k,v in sentinels.items():sys.modules[k]=v
  sr,_=api.calculate_supplied([R.request('TALIB::SMA')],lane='FINITE135',context_headers=header,load_payload=lambda:dto);check('ambient_aliases_restored',all(sys.modules.get(k)is v for k,v in sentinels.items()))
 finally:
  for k,v in previous.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v
 baseline=[asdict(x)for x in sr]
 # Cross group: finite -> approved39 -> approved210 quality-gap -> finite. Only small representatives.
 with api.isolated():
  sys.path.insert(0,str(N/'C_横截面34共享上下文_v36'));cfx=api.module('_B27_PUBLIC_CS_FIXTURE',ref(N/'C_横截面34共享上下文_v36/artificial_fixtures.py'));cs=cfx.fixture(nids=4,nperiods=260)
 q39=api.Registry39().request('FORMULAIC101:033');cross39,_=api.calculate_supplied([q39],lane='CS_RF39',context_headers={'CS_DAILY':dict(origin='ARTIFICIAL',frequency='daily')},load_payload=lambda:{'CS_DAILY':cs});check('cross39_daily_period_and_stringversion',len(cross39)==8 and all(x.period_convention=='YYYY-MM-DD'and type(x.original_definition_version)is str for x in cross39))
 with api.isolated():
  b24=api.base().base();m=b24.patched21();reg=m.Registry();core=m.module('_B27_FISCAL',reg.data['groups']['FISCAL155']['entry']);sys.modules['fiscal_context']=core;ffx=api.module('_B27_PUBLIC_FISCAL_FIXTURE',ref(N/'D_财报155上下文缺失与合并修复_v31/test_fiscal.py'));facts,fmeta=ffx.fixture()
 for ident in fmeta['identities'].values():ident['entity_scope']='ISSUER'
 fmeta['accounting_basis']=dict(m.ACCOUNTING);fmeta['report_range']=['2009-01-01','2020-12-31'];fmeta['field_units']={f:dict(m.UNIT)for f in fmeta['field_units']};security=next(iter(fmeta['identities']));fcalls=[]
 for s in ['JKP153:cash_at','OSAP:2026.10:GPlag']:
  r=reg.data['records'][s];fcalls.append(reg.call(s,request_id=s,security_id=security,period_id='202012',signal_at='2021-01-04T21:00:00Z',**{k:r[k]for k in ['source_version','project_version','input_basis','parameters','roles']}))
 for r in facts:r['quality'].pop('cashneq',None)
 cross210,_=api.calculate_supplied(fcalls,lane='MONTH_FISCAL210',context_meta=dict(version=m.VERSION,origin='ARTIFICIAL',fiscal=fmeta),load_payload=lambda:dict(monthly_rows=[],high52_rows=[],fiscal_facts=facts));check('cross210_quality_gap_local',[x.value_status for x in cross210]==['HELD','FINITE']);end,_=api.calculate_supplied([R.request('TALIB::SMA')],lane='FINITE135',context_headers=header,load_payload=lambda:dto);check('finite_after_cross_groups_exact',baseline==[asdict(x)for x in end]);check('all_final_aliases_restored',sys.path==paths and all(sys.modules.get(k)is v for k,v in aliases.items()))
 writer=api.module('_B27_OUTPUTROOT',ref(N/'B_阶段6统一调用_v18/output_handling.py'));sink=writer.OutputRoot(OUT,16*1024*1024)
 sink.write_bytes('feature_rows_ARTIFICIAL.json',(json.dumps([asdict(x)for x in rows],default=str,ensure_ascii=False,separators=(',',':'))+'\n').encode());sink.write_json('component_receipt_ARTIFICIAL.json',receipt)
 result=dict(status='EXECUTOR_PASS_SELECTED135_UNIFIED_ARTIFICIAL_API',PID=os.getpid(),exit_code=0,checks=checks,sources=135,rows=624,states=dict(Counter(x.value_status for x in rows)),kinds=dict(Counter(x.value_kind for x in rows)),payload_rows=receipt['payload_rows'],payload_bytes=receipt['payload_bytes'],loader_calls=1,old249_replays=0,cross249_targeted_rows=10,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_paid_or_oldvalue_trace_Beta_reads=0,new_math_count=0,effects=0)
 sink.write_json('result.json',result);sink.write_json('open_audit.json',events);print('PASS_B27',len(checks),result['PID'],len(rows),sink.used())
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'checks_completed.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise

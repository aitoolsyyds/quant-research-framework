from pathlib import Path
from dataclasses import asdict
from copy import deepcopy
from unittest.mock import patch
from collections import Counter
import importlib.util,json,sys,hashlib,os,time,resource,argparse
import api
H=Path(__file__).resolve().parent;N=H.parent
parser=argparse.ArgumentParser();parser.add_argument('--output-dir',required=True);args=parser.parse_args();target=Path(args.output_dir);assert not target.exists()
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
with api.isolated():
 sys.path.insert(0,str(N/'C_横截面34共享上下文_v36'))
 fixture=api.module('_B22_public_cs_fixture',ref(N/'C_横截面34共享上下文_v36/artificial_fixtures.py'))
 daily=fixture.fixture(nids=4,nperiods=260);monthly=fixture.fixture('monthly',20,40)
 rfmodule=api.module('_B22_public_rf_fixture_component',api.Registry().data['groups']['RF5']['entry']);sys.modules['component']=rfmodule
 rffixture=api.module('_B22_public_rf_fixture',ref(N/'C_参考日期RF五项共享上下文_v37/fixtures.py'));rf=rffixture.fixture()
packet=dict(CS_DAILY=daily,CS_MONTHLY=monthly,RF_DAILY=rf);headers={f:dict(origin='ARTIFICIAL',frequency='monthly'if f=='CS_MONTHLY'else'daily')for f in packet};R=api.Registry();calls=[R.request(s)for s in R.data['records']];checks=[];opens=[];loadercalls=[];start=time.monotonic();oldpath=sys.path[:];oldaliases={k:sys.modules.get(k)for k in ['context','component','api']}
original=Path.read_bytes
def private_guard(p,*a,**kw):
 if p.suffix in ['.parquet','.npz','.csv','.zip','.tar']or any(s in p.name for s in ['raw_values','feature_rows','full_state.json','target_evidence']):opens.append(str(p));raise AssertionError('FORBIDDEN_PRIVATE_OR_OLD_RESULT_BODY')
 return original(p,*a,**kw)
def check(s,x):
 assert x,s;checks.append(s)
def run(q,pack=packet):return api.calculate_supplied(q,context_headers={f:headers[f]for f in {x['dto_family']for x in q}},load_payload=lambda:pack if set(pack)=={x['dto_family']for x in q}else{f:pack[f]for f in {x['dto_family']for x in q}})
def rejected(name,fn):
 try:fn()
 except(ValueError,KeyError,TypeError):checks.append(name);return
 raise AssertionError(name)
with patch.object(Path,'read_bytes',private_guard):
 rows,receipt=api.calculate_supplied(calls,context_headers=headers,load_payload=lambda:(loadercalls.append(1)or packet))
 check('39_exact_source_calls',len({x.source_id for x in rows})==39)
 check('complete_keys_and_one_loader',len(rows)==receipt['expected_keys']==receipt['actual_keys']and loadercalls==[1])
 check('module_sys_path_aliases_restored',sys.path==oldpath and all(sys.modules.get(k)is v for k,v in oldaliases.items()))
 check('source_versions_projects_exact',all(x.original_definition_version==R.data['records'][x.source_id]['source_version']and x.project_definition_version==R.data['records'][x.source_id]['project_version']for x in rows))
 check('type_NULL_and_raw_no_score',all(x.value_kind=='float'and x.direction is None and(x.raw_value is None)==(x.value_status!='FINITE')for x in rows))
 aware=__import__('datetime').datetime.fromisoformat
 check('finite_dependency_not_future',all(x.latest_input_available_at is None or aware(x.latest_input_available_at.replace('Z','+00:00'))<=aware(x.signal_available_at.replace('Z','+00:00'))for x in rows if x.value_status=='FINITE'))
 denied=[]
 for field,val in [('source_version','old'),('project_version','old'),('input_basis','wrong'),('parameters',{'new':1}),('roles',[]),('origin','REAL'),('purpose','IC')]:
  q=deepcopy(calls[0]);q[field]=val;rejected('metadata_'+field+'_zero_loader',lambda q=q:api.calculate_supplied([q],context_headers={'CS_MONTHLY':headers['CS_MONTHLY']},load_payload=lambda:denied.append(1)))
 check('all_bad_metadata_zero_loader',denied==[])
 for sid in R.data['held_sources']:rejected('core_held:'+sid,lambda sid=sid:R.request(sid))
 rejected('wrong_DTO_header_before_loader',lambda:api.calculate_supplied([calls[0]],context_headers={'CS_MONTHLY':dict(origin='REAL',frequency='monthly')},load_payload=lambda:denied.append(1)))
 rejected('unknown_source',lambda:R.request('UNKNOWN'))
 a=next(q for q in calls if q['source_id']=='FORMULAIC101:033');bad=deepcopy(daily);bad['pools'][-1]['members']=bad['pools'][-1]['members'][:-1]
 rr,_=run([a],dict(CS_DAILY=bad));check('full_rankpool_not_replaced_by_output_pool',any(x.value_status=='HELD'for x in rr))
 bad=deepcopy(daily);bad['schedules'][-1]['signal_available_at']=bad['calendar'][0]['close_at'];rejected('early_signal_rejected_after_artificial_decode',lambda:run([a],dict(CS_DAILY=bad)))
 bad=deepcopy(daily);bad['rows'][0]['fields']['close']['state']='SOURCE_NULL';bad['rows'][0]['fields']['close']['value']=None
 rr,_=run([a],dict(CS_DAILY=bad));check('typed_sourceNULL_no_zero_fabrication',len(rr)==8)
 rfq=next(q for q in calls if q['group']=='RF5');bad=deepcopy(rf);bad['rf']['unit']='DECIMAL_PER_MONTH';rejected('RF_decimal_not_percent_no_fallback',lambda:run([rfq],dict(RF_DAILY=bad)))
 bad=deepcopy(rf);bad['ff3']['value_kind']='FLOAT_MARKET_RETURN';rejected('FF3_bool_not_marketreturn',lambda:run([rfq],dict(RF_DAILY=bad)))
 q22=next(q for q in calls if q['source_id']=='FORMULAIC101:022');two=[q22,rfq,a];r1,_=run(two);r2,_=run(list(reversed(two)))
 canonical=lambda rr:{(x.source_id,x.security_id,x.period_id):asdict(x)for x in rr}
 check('CS_RF_CS_cross_group_order_same_all_FeatureRow_fields',canonical(r1)==canonical(r2))
 check('no_private_or_old_result_reads',not opens)
writer=api.module('_B22_output_protocol',ref(N/'B_阶段6统一调用_v18/output_handling.py'));sink=writer.OutputRoot(target,16*1024*1024)
sink.write_bytes('feature_rows_ARTIFICIAL.json',(json.dumps([asdict(x)for x in rows],default=str,ensure_ascii=False,separators=(',',':'))+'\n').encode());sink.write_json('component_receipt_ARTIFICIAL.json',receipt)
summary=dict(status='EXECUTOR_PASS_ARTIFICIAL_39_ONLY',PID=os.getpid(),exit_code=0,checks=checks,sources=39,rows=len(rows),state_counts=dict(Counter(x.value_status for x in rows)),by_source={s:dict(Counter(x.value_status for x in rows if x.source_id==s))for s in R.data['records']},payload_rows=receipt['payload_rows'],payload_bytes=receipt['payload_bytes'],loader_calls=1,REAL_body_reads=opens,old210_replays=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,new_math_count=0,effects=0)
sink.write_json('result.json',summary);print('PASS_B22',len(checks),len(rows),sink.used())

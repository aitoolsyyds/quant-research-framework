from pathlib import Path
from decimal import Decimal
from dataclasses import asdict
from datetime import datetime
import sys,json,copy,hashlib,importlib.util,time,resource,os,traceback
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;B=A.parent/'B_阶段6统一调用_v20';PROJECT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');O=A/'own_public';O.mkdir(exist_ok=True)
def save(n,x):(O/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
bound=json.loads((A/'producer_binding.json').read_text());private=set(bound['private_result_paths']);blocked=[];opened=[];writes=[]
def hook(event,args):
 if event!='open':return
 p=args[0]
 if not isinstance(p,(str,bytes,os.PathLike)):return
 p=Path(p).resolve();mode=str(args[1]);flags=args[2]or 0;is_write=any(x in mode for x in ['w','a','x','+'])or bool(flags & (os.O_WRONLY|os.O_RDWR))
 if str(p).startswith(str(PROJECT)):
  if is_write:
   if not p.is_relative_to(A):blocked.append(dict(path=str(p),kind='UNAUTHORIZED_WRITE'));raise PermissionError('QA_WRITE_OUTSIDE_A35')
   writes.append(str(p))
  else:
   if str(p)in private or (p.suffix in ['.parquet','.csv','.gz','.zip','.npz']and not p.is_relative_to(A))or (p.name in ['raw_results.json','real_history.json']and not p.is_relative_to(A)):
    blocked.append(dict(path=str(p),kind='PRIVATE_READ_ATTEMPT'));raise PermissionError('QA_PRIVATE_BODY_FORBIDDEN')
   opened.append(str(p))
sys.addaudithook(hook)
sys.path.insert(0,str(B));import api,beta_adapter,dependencies,fixed_reader
checks=[];rejections=[]
def check(n,v,detail=None):
 if not v:raise AssertionError((n,detail))
 checks.append(dict(name=n,detail=detail))
def reject(n,fn,expected=(ValueError,KeyError,FileNotFoundError)):
 before=len(blocked)
 try:fn()
 except expected as e:check(n,len(blocked)==before,repr(e));rejections.append(dict(case=n,error=repr(e),private_read_attempts=len(blocked)-before));return
 raise AssertionError(n+' unexpectedly allowed')
def call_for(sid,registry):
 r=registry.data['records'][sid];t=r['routes'][0];return registry.call(sid,source_version=r['source_version'],project_version=t['project_version'],input_basis=t['input_basis'],parameters=t['parameters'],variant_key=t.get('variant_key'))
def run():
 start=time.monotonic();r=api.Registry();exp=json.loads((A/'expected_source_sets.json').read_text());rec=r.data['records'];accepted={sid for sid,x in rec.items()if x['accepted_case']};held=set(rec)-accepted
 check('exact533Ids',set(rec)==set(exp['source_universe']));check('exact527math',accepted==set(exp['math_accepted527']));check('exact6held',held==set(exp['held6']))
 old=json.loads((A.parent/'B_阶段6统一调用_v15/registry.json').read_text());legacy=[]
 for sid in exp['old518']:
  before=old['records'][sid];after=rec[sid];check('legacy sourceversion '+sid,before['source_version']==after['source_version'])
  fields=['route_id','project_version','input_basis','parameters','variant_key','registered_seed_start','guard_kind']
  b={t['route_id']:{k:t.get(k)for k in fields}for t in before['routes']};a={t['route_id']:{k:t.get(k)for k in fields}for t in after['routes']};check('legacy route semantics '+sid,a==b)
  c=call_for(sid,r);ref=r.current_reference(c);check('legacy preserves oldAPI '+sid,ref['kind']=='EXISTING_LEGACY518_ENTRY'and ref['api']['path'].endswith('B_阶段6统一调用_v15/api.py'));legacy.append(sid)
 case_rows=[]
 for sid in exp['new8']+exp['Beta']:
  c=call_for(sid,r);ref=r.current_reference(c);case_rows.append(dict(source_id=sid,reference=ref))
  expected='D24_TYPED_V19'if sid.endswith(('MeanRankRevGrowth','RDAbility'))else'HT_V17'if sid.startswith('TALIB::')else'D26_FIXED'if sid.endswith(('FirmAge','FirmAgeMom'))else'BETA_V2'
  check('new exactcase '+sid,ref==r.data['active_fixed_result_cases'][expected])
  if 'input'in ref:
   path=ref['input']['path'];check('active correct scopedartifact '+sid, ('B_D24声明类型确定性再发布_v19/'in path if expected=='D24_TYPED_V19'else 'B_HT日期修复真实恢复_v17/'in path if expected=='HT_V17'else '/group_D26_SHARED_MONTHLY_TARGET_CONTEXT/'in path))
 for sid in held:
  reject('held rejects '+sid,lambda sid=sid:r.call(sid,source_version=rec[sid]['source_version'],project_version='NONE',input_basis='NONE',parameters={}))
 plan=json.loads((B/'beta_payload_plan.json').read_text());sid=plan['source_id'];call=call_for(sid,r);binding=dict(role='daily_ret',fields=['stocks.closeadj','stocks.date'],output_unit=plan['unit']);scope=copy.deepcopy(api.SCOPE)
 api.metadata_preflight([call],scope,beta_binding=binding);api.metadata_preflight([call],dict(scope,signal_at='2021-01-04T21:00:00Z'),beta_binding=binding);check('exactfixedscopeandUTCinstant positive',True)
 for field,value in [('source_version','old'),('project_version','AUTHOR_CRSP'),('input_basis','UNKNOWN'),('parameters',dict(call['parameters'],min_valid_pairs=1)),('variant_key','unregistered'),('purpose','effectiveness')]:
  kw={k:call[k]for k in ['source_version','project_version','input_basis','parameters','variant_key','purpose']};kw[field]=value;reject('call wrong '+field,lambda kw=kw:r.call(sid,**kw))
 wrong=dict(call,route_id='bad');reject('wrong routeID',lambda:r.current_reference(wrong))
 reject('unknownsourceID',lambda:r.resolve('UNKNOWN',source_version='a',project_version='a',input_basis='a',parameters={}))
 for label,sc in [('badperiod',dict(scope,period_id='202013')),('otherperiod',dict(scope,period_id='202101')),('naiveclock',dict(scope,signal_at='2021-01-04T21:00:00')),('othersignal',dict(scope,signal_at='2021-01-05T21:00:00+00:00'))]:reject(label,lambda sc=sc:api.metadata_preflight([call],sc,beta_binding=binding))
 for field,value in [('role','market_me'),('fields',['stocks.close']),('output_unit','USD')]:
  bad=dict(binding);bad[field]=value;reject('binding wrong '+field,lambda bad=bad:api.metadata_preflight([call],scope,beta_binding=bad))
 reject('duplicate routecall',lambda:api.metadata_preflight([call,call],scope,beta_binding=binding))
 reject('legacy barred newconsumelane',lambda:api.metadata_preflight([call_for(legacy[0],r)],scope))
 reject('fake authorization rejects beforepayload',lambda:api.consume_fixed([call],scope=scope,execution=dict(authorization=dict(path=str(A/'not_authority.json'),bytes=0,sha256='0'*64),output_root=str(O/'never'),resume=False),beta_binding=binding))
 actualguards={'BETA_V2':dependencies.stage5_beta_guard()}
 for case in ['D24_TYPED_V19','HT_V17','D26_FIXED']:actualguards[case]=dependencies.stage5_other_guard(case,r.data['active_fixed_result_cases'][case]['source_ids'])
 check('actual4Stage5metadata guardcalls',len(actualguards)==4 and not blocked)
 # Strict schema and artificial scalar normalization, notBeta/Ols computation.
 import pyarrow as pa
 beta_adapter.validate_schema(beta_adapter.expected_schema(plan),plan)
 reject('float32schema',lambda:beta_adapter.validate_schema(beta_adapter.expected_schema(plan).set(1,pa.field('raw_value',pa.float32())),plan))
 ap=dict(plan,_manifest_sha256='a'*64);row=dict(source_id=sid,definition_version=plan['project_version'],month='2020-12',decision_at=scope['signal_at'],latest_required_assumed_at='2020-12-31T21:00:00Z',actual_published_at=None,actual_available_at=None)
 samples=[dict(row,permaticker=75001,raw_value=2.125,status=beta_adapter.FINITE),dict(row,permaticker=75002,raw_value=-3.5,status=beta_adapter.FINITE),dict(row,permaticker=75003,raw_value=0.0,status=beta_adapter.FINITE),dict(row,permaticker=75004,raw_value=None,status=beta_adapter.NULL)]
 out,loc=beta_adapter.normalize(samples,call,ap,part_ref=dict(path='ARTIFICIAL_NOT_REAL_PART',bytes=0,sha256='b'*64,proof=None),origin='ARTIFICIAL');check('nonconstant zero NULL exactfloat normalization',[x.raw_value for x in out]==[2.125,-3.5,0.0,None]and all(x.value_kind=='float'and x.security_id.startswith('ARTIFICIAL:')for x in out))
 for label,mut in [('nullvalue0',dict(raw_value=0.0)),('unknownstate',dict(status='SOURCE_NULL')),('wrongmonth',dict(month='2021-01')),('futureclock',dict(latest_required_assumed_at='2021-01-05T00:00:00Z')),('guessedactual',dict(actual_available_at='2020-12-01T00:00:00Z')),('invalidID',dict(permaticker=True))]:
  bad=dict(samples[-1],**mut);reject('normalize '+label,lambda bad=bad:beta_adapter.normalize([bad],call,ap,part_ref={},origin='ARTIFICIAL'))
 for value in [1,Decimal('2.125'),float('inf'),float('nan')]:
  bad=dict(samples[0],raw_value=value);reject('finite binary64 type '+repr(value),lambda bad=bad:beta_adapter.normalize([bad],call,ap,part_ref={},origin='ARTIFICIAL'))
 reject('duplicateclass normalization',lambda:beta_adapter.normalize([samples[0],samples[0]],call,ap,part_ref={},origin='ARTIFICIAL'))
 # Exact D24 declaration, synthetic wire built from public declaration, never cachedFeatureRows.
 numeric=json.loads((A.parent/'B_阶段6统一调用_v19/declared_numeric_contracts.json').read_text());declarations=numeric['records'];codec=dependencies.d24_codec();typed=[]
 for i,dc in enumerate(declarations):
  fake=asdict(out[0]);fake.update(source_id=dc['source_id'],project_definition_version=dc['project_version'],original_definition_version=dc['source_version'],parameter_hash=dc['parameter_hash'],unit_basis=dc['unit'],evidence_ref='unified:'+dc['route_id'],security_id='ARTIFICIAL:D24_'+str(i),raw_value='12345678901234567890.123456789012345678',value_kind='decimal')
  one=codec.deserialize_features(json.dumps([fake]))[0];check('D24exactDecimal '+dc['source_id'],one.raw_value==Decimal(fake['raw_value'])and type(one.raw_value)is Decimal)
  null=dict(fake,raw_value=None);check('D24NULL staysdecimal '+dc['source_id'],codec.deserialize_features(json.dumps([null]))[0].value_kind=='decimal')
  for label,values in [('wrongkind',dict(value_kind='float')),('wrongNULLkind',dict(value_kind='float',raw_value=None)),('floatwire',dict(raw_value=0.1)),('nonfinite',dict(raw_value='NaN'))]:
   bad=dict(fake,**values);reject('D24 '+label+dc['source_id'],lambda bad=bad:codec.deserialize_features(json.dumps([bad])))
  typed.append(asdict(one))
 # v18 writer reused in a tinyA-only fixture: cap, path, immutablefiles and lightweightrefs.
 writer=dependencies.output_writer();sink=writer.OutputRoot(O/'bounded_sink',400);sink.write_bytes('actual_run/part.bin',b'x'*200);sink.append_log('launcher.log','y'*200);reject('whole root cap beforewrite',lambda:sink.write_bytes('control.json',b'z'));check('cap no partialwrite',not(O/'bounded_sink/control.json').exists()and sink.used()==400)
 reject('no overwrite',lambda:sink.write_bytes('actual_run/part.bin',b'a'));reject('no parentescape',lambda:sink.write_bytes('../escape',b'a'));reject('no absolutepath',lambda:sink.write_bytes(str(O/'absolute'),b'a'));reject('negative counter',lambda:sink.ensure(-1))
 good=writer.OutputRoot(O/'compact_sink',2048);body=b'ARTIFICIAL';f=good.write_bytes('part.bin',body);pub=good.publish('summary.json',artifacts=[dict(path='part.bin',bytes=len(body),sha256=hashlib.sha256(body).hexdigest())],counts=dict(rows=1));check('only compact outputrefs',set(pub)=={'status','artifacts','counts'}and 'rows'not in pub)
 check('no private reads or outsidewrites',not blocked)
 save('registry_scope_checks.json',dict(total533=len(rec),accepted527=len(accepted),held6=sorted(held),legacy518=len(legacy),current_cases=case_rows,legacy_recomputed_here=False,allcurrentroutes=len([rt for rr in rec.values()for rt in rr['routes']])))
 save('actual_stage5_guards.json',actualguards);save('artificial_beta_rows.json',[asdict(x)for x in out]);save('artificial_d24_typed.json',typed);save('checks.json',checks);save('rejections.json',rejections)
 result=dict(status='PASS_PUBLIC_METADATA_ARTIFICIAL_QA_REAL_CONSUMPTION_UNTESTED',checks=len(checks),rejections=len(rejections),old518_semantics_checked=518,source_ids=533,math527=True,coreheld6=True,Beta_REAL_parts_opened=0,all_private_body_opens=0,formula_runs=0,writer_scope='tinyA-onlyfixture, notadopted REAL consumer run',PID=os.getpid(),exit=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,blocked=blocked,effects=0)
 save('result.json',result);save('io_audit.json',dict(project_metadata_and_code_read_paths=sorted(set(opened)),private_read_attempts=blocked,owned_writes=sorted(set(writes)),private_bodies_opened=0,method='Python open audit hook for private result path set/all project ParquetCSVZIPNPZ/GZ and forbidden outsideA writes; notOSsandbox'))
 print(json.dumps(result))
if __name__=='__main__':
 try:run()
 except Exception:save('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc(),blocked=blocked));raise

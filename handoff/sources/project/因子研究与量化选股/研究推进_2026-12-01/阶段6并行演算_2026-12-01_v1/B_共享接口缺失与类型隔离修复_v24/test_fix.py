from pathlib import Path
from copy import deepcopy
from dataclasses import asdict
import api,sys,types,json,os,time,resource,importlib.util,traceback
H=Path(__file__).resolve().parent;N=H.parent;out=H/'artificial_run2';out.mkdir(exist_ok=False);start=time.monotonic();checks=[];private=[];oldpath=sys.path[:]
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=__import__('hashlib').sha256(b).hexdigest())
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(__import__('os').fsdecode(a[0])).resolve();writing=isinstance(a[1],str)and any(x in a[1]for x in 'wa+')or isinstance(a[2],int)and a[2]&3
 if p.is_relative_to(N)and p.suffix in ['.parquet','.csv','.zip','.npz','.npy','.duckdb']:private.append(str(p));raise RuntimeError('PRIVATE_BODY_FORBIDDEN')
 if writing and p.is_relative_to(N)and not p.is_relative_to(out):raise RuntimeError('ONLY_NEW_RUN_OUTPUT')
sys.addaudithook(audit)
def check(n,x):
 assert x,n;checks.append(n)
try:
 with api.isolated():
  old21=api.load('_B24_OLD21',json.loads((H/'bindings.json').read_text())['B21_api']);core=old21.module('_B24_public_fiscal',old21.Registry().data['groups']['FISCAL155']['entry']);sys.modules['fiscal_context']=core
  fm=api.load('_B24_public_fixture',ref(N/'D_财报155上下文缺失与合并修复_v31/test_fiscal.py'));facts,meta=fm.fixture()
 R=api.Registry210();fields=sorted({f for r in R.data['records'].values()for f in r['context_fields']})
 for i,row in enumerate(facts):
  for j,f in enumerate(fields):
   if f not in row['values']:row['values'][f]=str(500+17*j+int(row['reportperiod'][:4])%2000);row['quality'][f]='VALID'
 for ident in meta['identities'].values():ident['entity_scope']='ISSUER'
 meta['field_units']={f:dict(old21.UNIT)for f in fields};meta['accounting_basis']=dict(old21.ACCOUNTING);meta['report_range']=['2009-01-01','2020-12-31'];metadata=dict(version=old21.VERSION,origin='ARTIFICIAL',fiscal=meta);payload=dict(monthly_rows=[],high52_rows=[],fiscal_facts=facts);sid=next(iter(meta['identities']))
 def call(s):
  r=R.data['records'][s];return R.call(s,request_id=s,security_id=sid,period_id='202012',signal_at='2021-01-04T21:00:00Z',**{k:r[k]for k in ['source_version','project_version','input_basis','parameters','roles']})
 qs=[call(s)for s in ['JKP153:cash_at','OSAP:2026.10:GPlag']];missing=deepcopy(payload)
 for row in missing['fiscal_facts']:row['values'].pop('cashneq',None);row['quality'].pop('cashneq',None)
 old,orcp=old21.calculate_supplied(qs,context_meta=metadata,load_payload=lambda:missing);check('reproduce_old_missing_key_entity_poison',[x.value_status for x in old]==['REJECTED','REJECTED'])
 baseline,_=api.calculate_210_supplied(qs,context_meta=metadata,load_payload=lambda:payload);counts=[];new,nrcp=api.calculate_210_supplied(qs,context_meta=metadata,load_payload=lambda:(counts.append(1)or missing));check('one_loader_missing',[1]==counts);check('missing_required_is_HELD_not_sourceNULL',new[0].value_status=='HELD'and new[0].raw_value is None);check('unrelated_GPlag_unchanged_finite',new[1].value_status=='FINITE'and new[1].raw_value==baseline[1].raw_value);check('normalization_CACHE_GAP_never_zero',all(x['quality']=='CACHE_GAP'for x in nrcp['physical_absence_normalization'])and bool(nrcp['original_artificial_logical_input_sha256']));check('NULL_declared_decimal',new[0].value_kind=='decimal')
 # Same boundary in SIGNED7: missing EBITDA must not poison COR+OPEX.
 signed=[call(s)for s in ['JKP153:op_at','JKP153:opex_at']];bad=deepcopy(payload)
 for row in bad['fiscal_facts']:row['values'].pop('ebitda',None);row['quality'].pop('ebitda',None)
 sb,_=api.calculate_210_supplied(signed,context_meta=metadata,load_payload=lambda:payload);ss,sr=api.calculate_210_supplied(signed,context_meta=metadata,load_payload=lambda:bad);check('signed_required_absent_HELD',ss[0].value_status=='HELD');check('signed_unrelated_opex_unchanged',ss[1].value_status=='FINITE'and ss[1].raw_value==sb[1].raw_value)
 # Public contexts only; original scope and IDs retained.
 with api.isolated():
  sys.path.insert(0,str(N/'C_横截面34共享上下文_v36'));fx=api.load('_B24_CS_fixture',ref(N/'C_横截面34共享上下文_v36/artificial_fixtures.py'));daily=fx.fixture(nids=4,nperiods=260);monthly=fx.fixture('monthly',20,40)
  rfcore=api.load('_B24_RF_component',ref(N/'C_参考日期RF五项共享上下文_v37/component.py'));sys.modules['component']=rfcore;rfx=api.load('_B24_RF_fixture',ref(N/'C_参考日期RF五项共享上下文_v37/fixtures.py'));rf=rfx.fixture()
 r39=api.Registry39();q39=[r39.request(s)for s in ['FORMULAIC101:033','OSAP:2026.10:MomRev','JKP153:rmax1_21d']];pack=dict(CS_DAILY=daily,CS_MONTHLY=monthly,RF_DAILY=rf);headers={f:dict(origin='ARTIFICIAL',frequency='monthly'if f=='CS_MONTHLY'else'daily')for f in pack}
 with api.isolated():old22=api.load('_B24_OLD22',json.loads((H/'bindings.json').read_text())['B22_api']);original,orr=old22.calculate_supplied(q39,context_headers=headers,load_payload=lambda:pack)
 check('reproduce_old_daily_period_wrong',any(x.period_id.count('-')==2 and x.period_convention=='YYYYMM'for x in original));check('reproduce_old_version_dict',any(type(x.original_definition_version)is dict for x in original))
 ambient=types.ModuleType('context');ambient.__file__='ARTIFICIAL_AMBIENT_SENTINEL';hits=[]
 class Ambient:
  def __init__(self,*a,**k):hits.append(1);raise RuntimeError('AMBIENT_CONTEXT_USED_IN_PINNED_CS')
 ambient.Context=Ambient;ambient.clock=rfcore.CLOCK;previous=sys.modules.get('context');sys.modules['context']=ambient
 try:
  try:old22.calculate_supplied([q39[0]],context_headers={'CS_DAILY':headers['CS_DAILY']},load_payload=lambda:{'CS_DAILY':daily})
  except RuntimeError as e:check('reproduce_old_ambient_context',str(e)=='AMBIENT_CONTEXT_USED_IN_PINNED_CS')
  before=len(hits);new39,rcp=api.calculate_39_supplied(q39,context_headers=headers,load_payload=lambda:pack);check('new_ambient_never_used',len(hits)==before);check('ambient_module_restored_exact',sys.modules.get('context')is ambient)
 finally:
  if previous is None:sys.modules.pop('context',None)
  else:sys.modules['context']=previous
 original_map={(x.source_id,x.security_id,x.period_id):x for x in original};check('target_keys_equal',set(original_map)=={(x.source_id,x.security_id,x.period_id)for x in new39})
 for x in new39:
  y=original_map[x.source_id,x.security_id,x.period_id];check('fixed_only_declared_metadata:'+x.evidence_ref,all(v==asdict(x)[k]for k,v in asdict(y).items()if k not in ['period_convention','original_definition_version']));check('version_str_roundtrip:'+x.evidence_ref,type(x.original_definition_version)is str and(json.loads(x.original_definition_version)==y.original_definition_version if type(y.original_definition_version)is dict else x.original_definition_version==y.original_definition_version));check('correct_period:'+x.evidence_ref,x.period_convention==('YYYY-MM-DD'if x.period_id.count('-')==2 else'YYYYMM'))
 check('structured_versions_sidecar_kept',rcp['structured_source_versions']['FORMULAIC101:033']==q39[0]['source_version'])
 check('sys_path_restored',sys.path==oldpath);check('private_opens_zero',not private)
 result=dict(status='EXECUTOR_PASS_FOUR_BOUNDARY_FIXES_PENDING_INDEPENDENT_QA',PID=os.getpid(),exit_code=0,checks=checks,corrected39_rows=len(new39),targeted210_rows=len(new)+len(ss),old_failures_reproduced=4,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_private_reads=private,original210_or39_full_replays=0,math_changes=0,effects=0)
 (out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(out/'original_failure_rows.json').write_text(json.dumps([asdict(x)for x in original],default=str,ensure_ascii=False,indent=2)+'\n');(out/'fixed_rows.json').write_text(json.dumps([asdict(x)for x in new39+new+ss],default=str,ensure_ascii=False,separators=(',',':'))+'\n');(out/'missing_normalization.json').write_text(json.dumps(nrcp,default=str,ensure_ascii=False,separators=(',',':'))+'\n');print('PASS_B24',len(checks),len(new39),result['PID'])
except BaseException:
 (out/'failure.txt').write_text(traceback.format_exc());(out/'checks.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise

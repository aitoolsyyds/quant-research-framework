"""New API calls on public artificial fixtures only; no old values or traces."""
from pathlib import Path
from datetime import date,timedelta
from dataclasses import asdict
from collections import Counter,defaultdict
from unittest.mock import patch
import json,hashlib,math,sys,copy,time,resource,importlib.util
import api
H=Path(__file__).resolve().parent;N=api.N;R=api.Registry();checks=[]
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
# Reuse the accepted public fixture generator, never its prior output file.
base=api.module('_B21_public_fixture_context',R.data['groups']['FISCAL155']['entry'])
with api.import_scope(['fiscal_context']):
 sys.modules['fiscal_context']=base
 fixture_module=api.module('_B21_public_fixture_definitions',ref(N/'D_财报155上下文缺失与合并修复_v31/test_fiscal.py'));facts,fm=fixture_module.fixture()
allfields=sorted({f for r in R.data['records'].values()for f in r['required_fields']})
for ident in fm['identities'].values():ident['entity_scope']='ISSUER'
for row in facts:
 y=int(row['reportperiod'][:4]);mo=int(row['reportperiod'][5:7]);k=list(fm['identities']).index(row['security_id'])
 for f in allfields:
  if f not in row['values']:row['values'][f]=str({'ebitda':2000,'opex':800,'intexp':300}.get(f,500)+7*(y-2009)**2+mo*mo+31*k);row['quality'][f]='VALID'
fm['field_units']={f:dict(api.UNIT)for f in allfields};fm['accounting_basis']=dict(api.ACCOUNTING);fm['report_range']=['2009-01-01','2020-12-31']
monthly=[];daily=[]
for k,sid in enumerate(fm['identities']):
 for m in range(1998*12,2021*12):
  label=f'{m//12:04d}-{m%12+1:02d}';nextlabel=f'{(m+1)//12:04d}-{(m+1)%12+1:02d}'
  monthly.append(dict(security_id=sid,month=label,origin='ARTIFICIAL',unit='DECIMAL_RETURN',basis='DECIMAL_RETURN',state='VALID',value=((m%11)-5)/1000+k*.0001+(m-1998*12)*.0000001,assumed_available_at=nextlabel+'-01T21:00:00Z',published_at=None,actual_available_at=None,locator='SYNTHETIC_MONTH:'+sid+label))
 for m in range(2019*12,2021*12):
  label=f'{m//12:04d}-{m%12+1:02d}'
  for day in [2,28]:
   d=date(m//12,m%12+1,day);daily.append(dict(security_id=sid,date=d.isoformat(),origin='ARTIFICIAL',unit='USD_PER_SHARE',basis='ALREADY_SPLIT_ADJUSTED_P',state='VALID',value=100+10*math.sin((m-2019*12)/3)+k*2+(day==28)*.7,assumed_available_at=(d+timedelta(days=1)).isoformat()+'T21:00:00Z',published_at=None,actual_available_at=None,locator='SYNTHETIC_DAILY_P:'+sid+d.isoformat()))
meta=dict(version=api.VERSION,origin='ARTIFICIAL',monthly=dict(unit='DECIMAL_RETURN',basis='DECIMAL_RETURN',frequency='MONTHLY_CALENDAR',origins={sid:'1998-01'for sid in fm['identities']},range=['1998-01','2020-12']),daily_P=dict(unit='USD_PER_SHARE',basis='ALREADY_SPLIT_ADJUSTED_P',frequency='DAILY_P_OBSERVATIONS',already_adjusted=True,identities=list(fm['identities']),range=['2019-01-01','2020-12-31']),fiscal=fm)
payload=dict(monthly_rows=monthly,high52_rows=daily,fiscal_facts=facts)
def call(source,sid,period,signal,request_id=None):
 rec=R.data['records'][source];return R.call(source,request_id=request_id or sid+':'+period+':'+source,security_id=sid,period_id=period,signal_at=signal,**{k:rec[k]for k in ['source_version','project_version','input_basis','parameters','roles']})
calls=[call(source,sid,period,signal)for sid in fm['identities']for period,signal in [('201912','2020-01-06T21:00:00Z'),('202012','2021-01-04T21:00:00Z')]for source in R.data['records']]
private_opens=[];original=Path.read_bytes
# Block original/derived REAL data extensions; public code/spec JSON is allowed.
def block(p,*a,**kw):
 if p.suffix in ['.parquet','.csv','.gz','.zip','.npz']or any(x in p.name for x in ['raw_values','target_evidence','full_state.json','feature_rows']):private_opens.append(str(p));raise AssertionError('REAL_DATA_OR_PRIOR_VALUES_FORBIDDEN')
 return original(p,*a,**kw)
load_calls=[];start=time.monotonic()
with patch.object(Path,'read_bytes',block):rows,receipt=api.calculate_supplied(calls,context_meta=meta,load_payload=lambda:(load_calls.append(True)or payload))
assert len(rows)==840 and len(load_calls)==1 and receipt['payload_loader_calls']==1 and len({r.source_id for r in rows})==210
bad=[(r.source_id,r.reason_codes)for r in rows if r.value_status=='REJECTED'];assert not bad,bad[:12];checks.append('210sources_840keys_all_called_no_rejections_one_loader')
assert {(r.source_id,r.security_id,r.period_id,r.evidence_ref)for r in rows}=={(c['source_id'],c['security_id'],c['period_id'],'supplied:'+R.data['records'][c['source_id']]['route_id']+':'+c['request_id'])for c in calls};checks.append('complete_unique_expected_request_keys')
assert all(r.direction is None and r.security_id.startswith('ARTIFICIAL:')for r in rows);checks.append('ARTIFICIAL_unscored_no_REAL_namespace')
assert all(x['asof_selections']==2 for x in receipt['fiscal_prepared'].values());checks.append('D31_two_score_asof_cache_reused_per_entity')
assert all(x['asof_selections']==2 for x in receipt['signed_component_receipt']['prepared'].values());checks.append('D32_original_shared_context_reused')
assert all(r.raw_value is None for r in rows if r.value_status in ['HELD','SOURCE_NULL','REJECTED']);checks.append('NULL_HELD_values_not_zero')
for r in rows:
 if r.raw_value is not None and r.latest_input_available_at is not None:assert api.aware(r.latest_input_available_at)<=api.aware(r.signal_available_at)
checks.append('finite_used_dependency_clock_not_after_signal')
# Isolated metadata failures happen before loader and do not block an unrelated valid call.
source='JKP153:cash_at';good=call(source,'ARTIFICIAL:A','202012','2021-01-04T21:00:00Z','good');wrong=dict(good,request_id='badrole',roles={'numeric_fields':['wrong']});ll=[];rr,rc=api.calculate_supplied([wrong,good],context_meta=meta,load_payload=lambda:(ll.append(1)or payload));assert [x.value_status for x in rr]==['REJECTED','FINITE']and len(ll)==1;checks.append('wrong_role_is_local_rejection')
ll=[];rr,rc=api.calculate_supplied([wrong],context_meta=meta,load_payload=lambda:(ll.append(1)or payload));assert not ll and rr[0].value_status=='REJECTED';checks.append('all_metadata_denied_zero_loader')
for name,alter in [('source_version',dict(source_version='OLD')),('project_version',dict(project_version='UNSIGNED')),('input_basis',dict(input_basis='REAL_CSV')),('parameters',dict(parameters={'arbitrary':1})),('purpose',dict(purpose='backtest'))]:
 ll=[];rr,rc=api.calculate_supplied([dict(good,**alter)],context_meta=meta,load_payload=lambda:(ll.append(1)or payload));assert not ll and rr[0].value_status=='REJECTED';checks.append('reject_'+name+'_before_loader')
for held in R.data['held_sources']:
 ll=[];rr,rc=api.calculate_supplied([dict(good,source_id=held)],context_meta=meta,load_payload=lambda:(ll.append(1)or payload));assert not ll and not rr and rc['all_rejected'];checks.append('held6_'+held)
for name,c,m in [('bad_period',dict(good,period_id='202013'),meta),('naive_clock',dict(good,signal_at='2021-01-04T21:00:00'),meta),('REAL_origin',good,dict(meta,origin='REAL'))]:
 ll=[]
 try:api.calculate_supplied([c],context_meta=m,load_payload=lambda:(ll.append(1)or payload))
 except ValueError:pass
 else:raise AssertionError(name)
 assert not ll;checks.append(name+'_before_loader')
# Known missing, unresolved gaps and future-used clocks stay distinct at the unified output.
for q,expected_state in [('SOURCE_MISSING','SOURCE_NULL'),('CACHE_GAP','HELD')]:
 pp=copy.deepcopy(payload)
 for row in pp['fiscal_facts']:
  if row['security_id']=='ARTIFICIAL:A':row['values']['cashneq']=None;row['quality']['cashneq']=q
 rr,_=api.calculate_supplied([good],context_meta=meta,load_payload=lambda:pp)
 assert rr[0].value_status==expected_state and rr[0].raw_value is None and rr[0].value_kind=='decimal';checks.append('fiscal_'+q+'_preserved_'+expected_state)
 future=copy.deepcopy(meta);future['fiscal']['model_clocks']={k:'2030-01-01T21:00:00Z'for k in future['fiscal']['model_clocks']}
 rr,_=api.calculate_supplied([good],context_meta=future,load_payload=lambda:payload);assert rr[0].value_status=='HELD'and rr[0].raw_value is None;checks.append('future_required_modelclock_HELD_not_valid_signal')
 other=call('OSAP:2026.10:GPlag','ARTIFICIAL:A','202012','2021-01-04T21:00:00Z','unrelated');wrongunit=copy.deepcopy(meta);wrongunit['fiscal']['field_units']['cashneq']['scale_power10']=6
 rr,_=api.calculate_supplied([good,other],context_meta=wrongunit,load_payload=lambda:payload);assert [x.value_status for x in rr]==['REJECTED','FINITE'];checks.append('bad_unit_rejects_affected_source_only')
 pp=copy.deepcopy(payload)
 for row in pp['fiscal_facts']:
  if row['security_id']=='ARTIFICIAL:A':row['issuer_id']='ARTIFICIAL:WRONG_ISSUER'
 bcall=dict(good,request_id='goodB',security_id='ARTIFICIAL:B');rr,_=api.calculate_supplied([good,bcall],context_meta=meta,load_payload=lambda:pp);assert [x.value_status for x in rr]==['REJECTED','FINITE'];checks.append('cross_issuer_payload_local_entity_rejection')
 sc=call('JKP153:op_at','ARTIFICIAL:A','202012','2021-01-04T21:00:00Z','signed7')
 for q,expected_state in [('SOURCE_MISSING','FINITE'),('CACHE_GAP','HELD')]:
  pp=copy.deepcopy(payload)
  for row in pp['fiscal_facts']:
   if row['security_id']=='ARTIFICIAL:A':row['values']['rnd']=None;row['quality']['rnd']=q
  rr,_=api.calculate_supplied([sc],context_meta=meta,load_payload=lambda:pp);assert rr[0].value_status==expected_state;checks.append('signedRD_'+q+'_'+expected_state)
# One literal balance ratio, independent of the dispatch implementation.
from fractions import Fraction
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
r0=next(x for x in rows if x.source_id=='JKP153:cash_at'and x.security_id=='ARTIFICIAL:A'and x.period_id=='202012');fact=next(x for x in facts if x['security_id']=='ARTIFICIAL:A'and x['dimension']=='ARQ'and x['reportperiod']=='2020-06-30');expected=Fraction(fact['values']['cashneq'])/Fraction(fact['values']['assets'])
with localcontext()as ctx:
 ctx.prec=80;ctx.rounding=ROUND_HALF_EVEN;expected_decimal=Decimal(expected.numerator)/Decimal(expected.denominator)
assert r0.raw_value==expected_decimal;checks.append('cash_at_literal_Fraction_and_Decimal80')
# Nonzero yearly-change variance supplements the baseline saleq_su zero-SD NULL case.
pp=copy.deepcopy(payload)
for row in pp['fiscal_facts']:
 row['values']['revenue']=str(int(row['values']['revenue'])+(int(row['reportperiod'][:4])-2008)**2)
supp_calls=[call('JKP153:saleq_su',sid,period,signal,'saleq_nonconstant:'+sid+period)for sid in fm['identities']for period,signal in [('201912','2020-01-06T21:00:00Z'),('202012','2021-01-04T21:00:00Z')]]
supp,supp_receipt=api.calculate_supplied(supp_calls,context_meta=meta,load_payload=lambda:pp);assert len(supp)==4 and all(x.value_status=='FINITE'for x in supp);checks.append('saleq_su_nondegenerate_variance_four_finite_artificial_cases')
counts={s:dict(Counter(x.value_status for x in rows if x.source_id==s))for s in R.data['records']};out=H/'artificial_runtime_v3';out.mkdir(exist_ok=False)
# Artificial artifacts only; use the existing output protocol even for the test delivery.
sp=importlib.util.spec_from_file_location('_B21_fixed_output_root',N/'B_阶段6统一调用_v18/output_handling.py');w=importlib.util.module_from_spec(sp);sp.loader.exec_module(w);sink=w.OutputRoot(out,16777216);wire=(json.dumps([asdict(x)for x in rows],default=str,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode();sink.write_bytes('feature_rows_ARTIFICIAL.json',wire)
sink.write_json('component_diagnostics_ARTIFICIAL.json',json.loads(json.dumps(receipt['component_diagnostics'],default=str,allow_nan=False)))
summary=dict(status='PASS_210_SOURCE_ARTIFICIAL_UNIFIED_CALLS_ONLY',PID=__import__('os').getpid(),checks=checks,source_count=210,rows=840,by_source=counts,payload_rows=receipt['payload_rows'],payload_bytes=receipt['payload_bytes'],metadata_bytes=receipt['metadata_bytes'],loader_calls=receipt['payload_loader_calls'],fiscal_prepared=receipt['fiscal_prepared'],REAL_data_opens=private_opens,actual_Stage5_calls=0,new_math_coverage=0,effects=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
summary['supplementary_program_coverage']=dict(source_id='JKP153:saleq_su',rows=4,state='FINITE',not_effect_sample=True);sink.write_bytes('supplemental_saleq_ARTIFICIAL.json',(json.dumps([asdict(x)for x in supp],default=str,ensure_ascii=False,separators=(',',':'))+'\n').encode());sink.write_json('result.json',summary);print('PASS_V21_SUPPLIED',len(checks),len(rows),sink.used())

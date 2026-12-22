from pathlib import Path
from unittest.mock import patch
from collections import Counter
import copy,json,os,sys
from api import Registry,metadata_preflight,SCOPE,H
from beta_adapter import normalize,expected_schema,validate_schema
from fixed_reader import preflight
from dependencies import stage5_beta_guard,stage5_other_guard
initial_paths=list(sys.path);r=Registry();plan=json.loads((H/'beta_payload_plan.json').read_text());sid=plan['source_id'];rt=r.data['records'][sid]['routes'][0];call=r.call(sid,source_version=plan['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters']);binding=dict(role='daily_ret',fields=['stocks.closeadj','stocks.date'],output_unit=plan['unit']);checks=[]
assert r.data['counts']['math_accepted']==527 and len(r.data['records'])==533 and len([x for x in r.data['records'].values()if not x['accepted_case']])==6;checks.append('533_527_6_exact_denominator')
metadata_preflight([call],SCOPE,beta_binding=binding);checks.append('exact_beta_metadata_positive')
metadata_preflight([call],dict(SCOPE,signal_at='2021-01-04T21:00:00Z'),beta_binding=binding);checks.append('same_aware_instant_UTC_Z_equivalent')
import pyarrow as pa
validate_schema(expected_schema(plan),plan);checks.append('declared_schema_positive')
try:validate_schema(expected_schema(plan).set(1,pa.field('raw_value',pa.float32())),plan)
except ValueError:checks.append('float32_schema_rejected')
else:raise AssertionError('schemafloat32')
assert r.data['active_fixed_result_cases']['D24_TYPED_V19']['input']['path'].endswith('B_D24声明类型确定性再发布_v19/feature_rows_declared_decimal.json');checks.append('D24_active_typedV19_not_oldB15')
# No private bodies: all registered result pins, including JSONs, are classified as data.
private={Path(x['path']).resolve()for x in plan['parts']}
for c in r.data['active_fixed_result_cases'].values():
 if 'input'in c:private.add(Path(c['input']['path']).resolve())
opened=[];metadata_paths=set();read=Path.read_bytes;original_open=Path.open

def trap(p,*a,**kw):
 if p.resolve()in private or p.suffix in ['.parquet','.csv','.gz','.zip','.npz']:opened.append(str(p));raise AssertionError('PRIVATE_PAYLOAD_NOT_AUTHORIZED')
 return read(p,*a,**kw)
def track(p,*a,**kw):
 mode=a[0]if a else kw.get('mode','r')
 if 'r'in mode and p.suffix=='.json'and str(p.resolve()).startswith('/Users/LOCAL_USER/Documents/项目/量化研究/'):metadata_paths.add(str(p.resolve()))
 return original_open(p,*a,**kw)
with patch.object(Path,'read_bytes',trap),patch.object(Path,'open',track):
 for held,rec in r.data['records'].items():
  if rec['accepted_case']:continue
  try:r.call(held,source_version=rec['source_version'],project_version='NONE',input_basis='NONE',parameters={})
  except ValueError as e:assert str(e)=='HELD_CORE_SOURCE_NO_NUMERIC_CALL';checks.append('held_reject_'+held)
  else:raise AssertionError(held)
 for name,args in [('old_version',dict(source_version='old')),('wrong_project',dict(project_version='AUTHOR_CRSP')),('wrong_basis',dict(input_basis='SINGLE_CLASS_ME')),('wrong_parameters',dict(parameters=dict(rt['parameters'],min_valid_pairs=1))),('wrong_variant',dict(variant_key='any'))]:
  data={k:call[k]for k in ['source_version','project_version','input_basis','parameters','variant_key']};data.update(args)
  try:r.call(sid,**data)
  except ValueError:checks.append(name)
  else:raise AssertionError(name)
 try:r.call(sid,source_version=plan['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],purpose='backtest')
 except ValueError:checks.append('effect_purpose_rejected')
 else:raise AssertionError('backtest')
 try:r.resolve('UNKNOWN',source_version='none',project_version='none',input_basis='none',parameters={})
 except KeyError:checks.append('unknown_id_rejected')
 else:raise AssertionError('unknown')
 for name,scope,b in [('invalid_period',dict(SCOPE,period_id='202013'),binding),('new_period',dict(SCOPE,period_id='202101'),binding),('future_signal',dict(SCOPE,signal_at='2021-02-01T21:00:00+00:00'),binding),('wrong_role',SCOPE,dict(binding,role='MarketCapitalization')),('wrong_field',SCOPE,dict(binding,fields=['stocks.close'])),('wrong_unit',SCOPE,dict(binding,output_unit='USD'))]:
  try:metadata_preflight([call],scope,beta_binding=b)
  except ValueError:checks.append(name)
  else:raise AssertionError(name)
 try:preflight([call],SCOPE,dict(authorization=dict(path=str(H/'fake.json'),bytes=0,sha256='0'*64),output_root=str(H/'never'),resume=False),beta_binding=binding)
 except ValueError as e:assert str(e)=='EXACT_NEW_V20_RESULT_READ_ADOPTION';checks.append('missing_new_adoption_zero_private_open')
 else:raise AssertionError('fake authority')
 assert not opened
 # Actual Stage5 metadata-only call, no facts method invoked.
 actual_stage5=stage5_beta_guard();checks.append('actual_original_Stage5_beta_role_metadata_gate')
 previous_guards={}
 for case in ['D24_TYPED_V19','HT_V17','D26_FIXED']:
  previous_guards[case]=stage5_other_guard(case,r.data['active_fixed_result_cases'][case]['source_ids']);checks.append('actual_previous_guard_'+case)
assert sys.path==initial_paths
art_plan=dict(plan,_manifest_sha256='a'*64);base=dict(source_id=sid,definition_version=plan['project_version'],month='2020-12',decision_at=SCOPE['signal_at'],latest_required_assumed_at='2020-12-01T21:00:00+00:00',actual_available_at=None,actual_published_at=None);samples=[dict(base,permaticker=990011,raw_value=.125,status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'),dict(base,permaticker=990012,raw_value=-.75,status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'),dict(base,permaticker=990013,raw_value=None,status='NATIVE_LT72_VALID_PAIRS')];out,loc=normalize(samples,call,art_plan,part_ref=dict(path='ARTIFICIAL_NO_REAL_PART',sha256='b'*64,proof=None),origin='ARTIFICIAL');assert [x.raw_value for x in out]==[.125,-.75,None]and all(x.value_kind=='float'for x in out);assert all(x.security_id.startswith('ARTIFICIAL:')for x in out);checks.append('artificial_nonconstant_and_NULL_declared_float')
for name,change in [('null_not_zero',dict(raw_value=0.)),('nonfinite',dict(raw_value=float('nan'),status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT')),('unknown_status',dict(status='SOURCE_NULL')),('wrong_month',dict(month='2021-01')),('future_modelclock',dict(latest_required_assumed_at='2021-01-05T21:00:00+00:00')),('actual_publication_guess',dict(actual_published_at='2020-12-01'))]:
 x=dict(samples[-1],**change)
 try:normalize([x],call,art_plan,part_ref={},origin='ARTIFICIAL')
 except ValueError:checks.append(name)
 else:raise AssertionError(name)
# Legacy references retained, not silently executed via the new result-reader lane.
legacy=next(s for s,x in r.data['records'].items()if x['execution_state']=='LEGACY518_EXISTING_ENTRY_PRESERVED');rec=r.data['records'][legacy];t=rec['routes'][0];lc=r.call(legacy,source_version=rec['source_version'],project_version=t['project_version'],input_basis=t['input_basis'],parameters=t['parameters'],variant_key=t.get('variant_key'));assert r.current_reference(lc)['kind']=='EXISTING_LEGACY518_ENTRY';checks.append('legacy518_existing_entry_preserved_not_recomputed')
imports=sorted({str(Path(m.__file__).resolve())for m in list(sys.modules.values())if getattr(m,'__file__',None)and str(Path(m.__file__).resolve()).startswith('/Users/LOCAL_USER/Documents/项目/量化研究/')and Path(m.__file__).suffix=='.py'})
(H/'public_result.json').write_text(json.dumps(dict(status='PASS_CODE_METADATA_ARTIFICIAL_ONLY_REAL_CONSUMPTION_NOT_RUN',PID=os.getpid(),checks=checks,actual_Stage5=actual_stage5,actual_previous_eight_Stage5=previous_guards,actual_project_source_import_paths=imports,actual_metadata_read_paths=sorted(metadata_paths),private_payload_opens=opened,Beta_payload_reads=0,REAL_payload_reads=0,formula_runs=0,effects=0,counts=r.data['counts']),ensure_ascii=False,indent=2)+'\n');print('PASS_V20_PUBLIC',len(checks))

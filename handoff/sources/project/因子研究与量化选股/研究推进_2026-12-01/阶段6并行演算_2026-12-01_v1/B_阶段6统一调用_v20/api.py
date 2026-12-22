"""Fixed-release resolver and adopted result-consumption lane; no new formula engine."""
from pathlib import Path
import json,hashlib
from datetime import datetime
H=Path(__file__).resolve().parent
SCOPE={'version':'FIXED_ACCEPTED_CASE_V20','period_id':'202012','signal_at':'2021-01-04T21:00:00+00:00'}
def canonical(x):return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)
def scope_matches(actual,expected):
 if type(actual)is not dict or set(actual)!=set(expected):return False
 if actual.get('version')!=expected['version']or actual.get('period_id')!=expected['period_id']:return False
 try:
  if type(actual['signal_at'])is not str:return False
  a=datetime.fromisoformat(actual['signal_at']);b=datetime.fromisoformat(expected['signal_at'])
  return a.tzinfo is not None and b.tzinfo is not None and a==b
 except (ValueError,TypeError):return False
class Registry:
 def __init__(self):self.path=H/'registry.json';self.data=json.loads(self.path.read_text())
 def resolve(self,source_id,*,source_version,project_version,input_basis,parameters,variant_key=None):
  if source_id not in self.data['records']:raise KeyError('UNKNOWN_SOURCE_ID')
  record=self.data['records'][source_id]
  if not record['accepted_case']:raise ValueError('HELD_CORE_SOURCE_NO_NUMERIC_CALL')
  if source_version!=record['source_version']:raise ValueError('EXACT_SOURCE_VERSION_REQUIRED')
  needle=canonical(dict(project_version=project_version,input_basis=input_basis,parameters=parameters,variant_key=variant_key));matches=[rt for rt in record['routes']if canonical({k:rt.get(k)for k in ['project_version','input_basis','parameters','variant_key']})==needle]
  if len(matches)!=1:raise ValueError('EXACT_REGISTERED_PROJECT_BASIS_PARAMETERS_VARIANT')
  return matches[0]
 def call(self,source_id,*,source_version,project_version,input_basis,parameters,variant_key=None,purpose='stage6_numeric_validation'):
  if purpose!='stage6_numeric_validation':raise ValueError('NO_EFFECT_SCORE_WEIGHT_OR_BACKTEST_PURPOSE')
  rt=self.resolve(source_id,source_version=source_version,project_version=project_version,input_basis=input_basis,parameters=parameters,variant_key=variant_key)
  return dict(source_id=source_id,source_version=source_version,project_version=project_version,input_basis=input_basis,parameters=parameters,variant_key=variant_key,purpose=purpose,route_id=rt['route_id'])
 def current_reference(self,call):
  rt=self.resolve(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']})
  if call!=self.call(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']}):raise ValueError('EXACT_CANONICAL_CALL')
  case=rt.get('active_result_case')
  return self.data['active_fixed_result_cases'][case]if case else dict(kind='EXISTING_LEGACY518_ENTRY',api=self.data['active_legacy_entry'],opaque_writer_not_migrated_to_v18=True)

def metadata_preflight(calls,scope,*,beta_binding=None):
 if not calls:raise ValueError('NONEMPTY_CALL_SET')
 r=Registry();cases={};seen=set()
 for call in calls:
  ref=r.current_reference(call)
  if call['route_id']in seen:raise ValueError('DUPLICATE_ROUTE_CALL')
  seen.add(call['route_id'])
  if ref['kind']=='EXISTING_LEGACY518_ENTRY':raise ValueError('LEGACY518_RETAINED_AT_EXACT_EXISTING_ENTRY_NOT_NEW_CASE_LANE')
  if not scope_matches(scope,ref['scope']):raise ValueError('EXACT_FIXED_CASE_SCOPE_NO_RETIMING')
  rt=r.resolve(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']});cases.setdefault(rt['active_result_case'],[]).append(call)
 if 'BETA_V2'in cases:
  p=json.loads((H/'beta_payload_plan.json').read_text());expected=dict(role='daily_ret',fields=['stocks.closeadj','stocks.date'],output_unit=p['unit'])
  if beta_binding!=expected:raise ValueError('EXACT_BETA_ROLE_FIELDS_UNIT_BINDING')
 return r,cases

def consume_fixed(calls,*,scope,execution,beta_binding=None):
 from fixed_reader import consume
 return consume(calls,scope,execution,beta_binding=beta_binding)

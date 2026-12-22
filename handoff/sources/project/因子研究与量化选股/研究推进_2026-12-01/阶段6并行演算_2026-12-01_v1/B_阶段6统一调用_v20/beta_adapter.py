"""Normalize accepted typed Beta outputs; never compute a new Beta or tail."""
from dataclasses import asdict
from datetime import datetime
import math,hashlib,json
from api import canonical
from dependencies import feature_types
FINITE='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT';NULL='NATIVE_LT72_VALID_PAIRS'
def instant(value):
 if type(value)is not str:raise ValueError('AWARE_TIME_STRING_REQUIRED')
 t=datetime.fromisoformat(value)
 if t.tzinfo is None:raise ValueError('AWARE_TIME_REQUIRED')
 return t

def normalize(rows,call,plan,*,part_ref,origin):
 if origin not in ['REAL_ACCEPTED_CACHE','ARTIFICIAL']:raise ValueError('DECLARED_INPUT_ORIGIN_REQUIRED')
 if call['source_id']!=plan['source_id']or call['project_version']!=plan['project_version']or call['parameters']!=plan['parameters']or call['input_basis']!=plan['input_basis']or call['source_version']!=plan['source_version']:raise ValueError('EXACT_BETA_PROFILE')
 score=instant(plan['scope']['signal_at']);output=[];locators=[];seen=set()
 for ordinal,r in enumerate(rows):
  pid=r['permaticker']
  if type(pid)is not int or pid<=0 or pid in seen:raise ValueError('EXACT_UNIQUE_NATIVE_CLASS_KEY')
  seen.add(pid)
  if r['source_id']!=plan['source_id']or r['definition_version']!=plan['project_version']or r['month']!='2020-12'or instant(r['decision_at'])!=score:raise ValueError('EXACT_BETA_SOURCE_PERIOD_DECISION')
  if r['actual_available_at']is not None or r['actual_published_at']is not None:raise ValueError('NO_ASSERTED_ACTUAL_PUBLICATION_TIME')
  state=r['status'];value=r['raw_value']
  if state==FINITE:
   if type(value)is not float or not math.isfinite(value):raise ValueError('DECLARED_FINITE_BINARY64_BETA')
  elif state==NULL:
   if value is not None:raise ValueError('LT72_VALUE_MUST_REMAIN_NULL_NOT_ZERO')
  else:raise ValueError('ONLY_ACCEPTED_FIXED_CASE_STATES')
  latest=r['latest_required_assumed_at']
  if latest is not None and instant(latest)>score:raise ValueError('BETA_INPUT_AFTER_DECISION')
  if state==FINITE and latest is None:raise ValueError('FINITE_BETA_DEPENDENCY_CLOCK_REQUIRED')
  sid=('SHARADAR:'if origin=='REAL_ACCEPTED_CACHE'else'ARTIFICIAL:')+str(pid)
  feature=feature_types().FeatureRow(plan['source_id'],plan['project_version'],plan['source_version'],'ACCEPTED_TYPED_BETA_CACHE_CONSUMER_V20','NAMED_NATIVE_CACHED_CASE_ONLY',hashlib.sha256(canonical(call['parameters']).encode()).hexdigest(),plan['_manifest_sha256'],'BetaTailRisk',sid,'202012','YYYYMM',score.isoformat(),latest,'APPROVED_ASSUMED_NATIVE_AND_OWN_MONTH_REFERENCE','FROZEN_D28_V2_REFERENCE_WINDOW_CLOCKS',value,'float',plan['unit'],state,()if value is not None else(state,),'unified:'+call['route_id'],None)
  output.append(feature);locators.append(dict(source_id=plan['source_id'],security_id=sid,result_part={k:part_ref[k]for k in ['path','bytes','sha256']if k in part_ref},result_part_physical_ordinal=ordinal,source_window_proof=part_ref.get('proof'),proof_join=dict(permaticker=pid),actual_available_at=None,actual_published_at=None))
 return output,locators

def expected_schema(plan):
 import pyarrow as pa
 types={'int64':pa.int64(),'float64':pa.float64(),'string':pa.string(),'timestamp[ns,UTC]':pa.timestamp('ns',tz='UTC')}
 return pa.schema([(name,types[kind])for name,kind in plan['schema_from_producer_code']])
def validate_schema(schema,plan):
 if not schema.equals(expected_schema(plan),check_metadata=False):raise ValueError('EXACT_TYPED_BETA_RESULT_SCHEMA')

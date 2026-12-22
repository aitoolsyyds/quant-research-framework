"""Selected527 thin supplied-REAL dispatcher. Querying stored outputs is not implemented here."""
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
from datetime import datetime
from collections import Counter
import math
from support import catalog,canonical,digest,isolated,READS
import family_adapters
VERSION='D46_SUPPLIED_REAL_THIN_DISPATCHER_V1';PURPOSE='stage6_real_numeric_validation'
def clock(x):
 d=datetime.fromisoformat(x.replace('Z','+00:00'))if type(x)is str else x
 if not isinstance(d,datetime)or d.tzinfo is None:raise ValueError('EXPLICIT_AWARE_CLOCK')
 return d

def request(source_id,scope_manifest,request_id=None):
 rec=catalog()['records'].get(source_id)
 if rec is None:raise ValueError('UNKNOWN_OR_SKIPPED_SOURCE')
 bid=rec['batch_id'];meta=scope_manifest['contexts'][bid];ids=meta.get('output_ids_by_source',{}).get(source_id,meta.get('output_ids'))
 return dict(request_id=request_id or source_id,source_id=source_id,source_version=deepcopy(rec['source_version']),project_version=rec['effective_project_version'],parameters=deepcopy(rec['parameters']),components=deepcopy(rec['components']),security_ids=deepcopy(ids),score_period=scope_manifest['period_id'],signal_available_at=scope_manifest['signal_available_at'],purpose=PURPOSE,context_id=meta['context_id'],source_contract_hash=rec['contract_hash'])

def header(batch_id,output_ids,*,origin='ARTIFICIAL_SYNTHETIC',input_hash,reference_manifest,**extra):
 b=catalog()['batches'][batch_id]
 return dict(batch_id=batch_id,origin=origin,context_id=batch_id+':'+input_hash,output_ids=list(output_ids),input_manifest_hash=input_hash,prepared_context_hash=input_hash,unit_policy_id=digest(b['scope']),reference_manifest=reference_manifest,**extra)

def scope(contexts,origin='ARTIFICIAL_SYNTHETIC'):
 return dict(version=VERSION,origin=origin,period_id='202012',signal_available_at='2021-01-04T21:00:00+00:00',contexts=contexts,operation='CALCULATE_FROM_SUPPLIED_TYPED_INPUTS')

def validate_manifest(m):
 if type(m)is not dict or m.get('version')!=VERSION or m.get('origin')not in ['REAL','ARTIFICIAL_SYNTHETIC']or m.get('operation')!='CALCULATE_FROM_SUPPLIED_TYPED_INPUTS':raise ValueError('EXACT_REAL_OR_EXPLICIT_PUBLIC_SYNTHETIC_SCOPE')
 if m.get('period_id')!='202012'or clock(m.get('signal_available_at'))!=clock('2021-01-04T21:00:00+00:00'):raise ValueError('FIXED_ACCEPTED_202012_SCOPE_NO_RETIMING')
 for bid,h in m.get('contexts',{}).items():
  if bid not in catalog()['batches']or h.get('batch_id')!=bid or h.get('origin')!=m['origin']:raise ValueError('CONTEXT_FAMILY_ORIGIN')
  if h.get('unit_policy_id')!=digest(catalog()['batches'][bid]['scope']):raise ValueError('EXACT_FIELD_ROLE_UNIT_POLICY')
  if not h.get('input_manifest_hash')or not h.get('prepared_context_hash')or not h.get('reference_manifest'):raise ValueError('EXPLICIT_INPUT_PREPARED_REFERENCE_BINDING')

def rows_expected(q):return {(s,c)for s in q['security_ids']for c in q['components']}
def normalize(q,rec,native,m,h,component):
 raw=next((native[k]for k in ['raw_exact','raw_decimal80_text','raw_value','raw','value']if k in native),None);native_state=native.get('value_status',native.get('state',native.get('status','UNKNOWN_STATE')))
 state=family_adapters.state(rec['batch_id'],native_state,raw);reason=native.get('reason',native.get('reason_codes',native.get('reasons',native_state)))
 if isinstance(reason,str):reasons=[reason]if reason else[]
 else:reasons=list(reason or[])
 kinds=rec['raw_kind_contract'];kind=kinds.get(component)if isinstance(kinds,dict)else kinds
 if isinstance(kind,list):kind=kind[rec['components'].index(component)]
 kind={'float':'float64','decimal':'decimal80_text'}.get(kind,kind);kind=kind or'float64'
 exact=None
 try:
  if raw is not None:
   if type(raw)is bool:raise TypeError('BOOL_NOT_NUMERIC')
   if kind=='integer':
    if type(raw)is not int:raise TypeError('EXACT_INTEGER_REQUIRED')
   elif kind=='rational_exact':exact=Fraction(raw);raw=exact
   elif kind=='decimal80_text':exact=str(raw);raw=Decimal(raw)
   elif kind=='float64':
    if not isinstance(raw,(int,float))or isinstance(raw,Decimal):raise TypeError('NO_DECIMAL_OR_RATIONAL_FLOAT_DOWNCAST')
    raw=float(raw)
   else:raise TypeError('UNKNOWN_DECLARED_KIND:'+str(kind))
   if isinstance(raw,Decimal)and not raw.is_finite()or isinstance(raw,float)and not math.isfinite(raw):raise TypeError('NONFINITE_OUTPUT')
 except (ValueError,TypeError,ArithmeticError)as e:raw=None;state='HELD';reasons.append('OUTPUT_TYPE:'+str(e))
 at=native.get('latest_input_available_at',native.get('latest_required_assumed_or_modeled_at',native.get('latest_dependency_available_at',native.get('latest_required_assumed_at',native.get('assumed_available_at')))))
 if at is not None:
  try:
   at=clock(at).isoformat()
   if clock(at)>clock(q['signal_available_at']):raise ValueError('FUTURE_REQUIRED_INPUT')
  except (ValueError,TypeError)as e:raw=None;state='HELD';reasons.append(str(e));at=None
 if state=='FINITE'and(raw is None or at is None):raw=None;state='HELD';reasons.append('FINITE_REQUIRES_VALUE_AND_REQUIRED_CLOCK')
 if state!='FINITE':raw=None
 for k in ['actual_published_at','actual_available_at','published_at','available_at']:
  if native.get(k)is not None:raw=None;state='HELD';reasons.append('UNPROVED_ACTUAL_PUBLICATION:'+k)
 sid=native.get('security_id')or('SHARADAR:'+str(native['permaticker'])if 'permaticker'in native else None)
 if sid not in q['security_ids']:raise ValueError('OUTPUT_NATIVE_ID_NOT_REQUESTED')
 nativeid=int(sid.split(':')[1])if sid.startswith('SHARADAR:')else None
 return dict(source_id=q['source_id'],component_id=component,security_id=sid,native_security_id=nativeid,source_version=deepcopy(q['source_version']),project_version=q['project_version'],registration_project_version=rec['registration_scope_project_version'],parameters=deepcopy(q['parameters']),parameter_hash=digest(q['parameters']),context_manifest_hash=digest(h),input_manifest_hash=h['input_manifest_hash'],prepared_context_hash=h['prepared_context_hash'],reference_scope_id=h['reference_manifest'],origin='REAL'if m['origin']=='REAL'else'ARTIFICIAL',synthetic=m['origin']!='REAL',period_id=q['score_period'],observation_endpoint=native.get('period_id',native.get('period',native.get('month'))),period_convention='YYYYMM',signal_available_at=q['signal_available_at'],latest_input_available_at=at,actual_published_at=None,actual_available_at=None,raw_value=raw,raw_kind=kind,raw_exact=None if exact is None else str(exact),state=state,native_state=native_state,reason_codes=reasons,unit_basis=native.get('unit_basis',native.get('output_unit',native.get('unit','BOUND_SOURCE_COMPONENT_UNITS'))),dependency_locator=native.get('dependency_trace_root',native.get('dependency_locators',native.get('input_locators',native.get('used',native.get('input_locator'))))),component_execution_version=native.get('execution_version',native.get('adapter_version',native.get('context_version',native.get('version')))),dispatcher_version=VERSION,score=None,adoption_or_order=False)

def rejected(q,rec,m,h,reason,state='REJECTED'):
 return [normalize(q,rec,dict(security_id=s,raw=None,status=state,reason=reason),m,h,c)for s,c in sorted(rows_expected(q))]

def calculate_real(requests,context_factory,scope_manifest):
 validate_manifest(scope_manifest);m=deepcopy(scope_manifest);R=catalog()['records']
 if type(requests)is not list or not requests or len(requests)>527:raise ValueError('EXPLICIT_NONEMPTY_REQUESTS_MAX527')
 if len({q.get('request_id')for q in requests})!=len(requests):raise ValueError('UNIQUE_REQUEST_IDS')
 if len({q.get('source_id')for q in requests})!=len(requests):raise ValueError('ONE_EXACT_SOURCE_CALL_PER_BATCH')
 rows=[];valid=[];decisions=[]
 for q in requests:
  sid=q.get('source_id');rec=R.get(sid)
  if rec is None:raise ValueError('UNKNOWN_OR_SKIPPED_SOURCE:'+str(sid))
  h=m['contexts'].get(rec['batch_id'])
  if h is None:raise ValueError('MISSING_REQUIRED_CONTEXT_METADATA')
  expected=request(sid,m,q.get('request_id'))
  if canonical(q)!=canonical(expected)or not q['security_ids']or len(q['security_ids'])!=len(set(q['security_ids'])):
   rows.extend(rejected(expected,rec,m,h,'EXACT_SOURCE_VERSION_PARAMETERS_COMPONENTS_KEYS'));decisions.append(dict(source_id=sid,state='REJECTED',before_prepare=True));continue
  valid.append((q,rec,h));decisions.append(dict(source_id=sid,state='ADMITTED_TYPED_SCOPE_ONLY',standalone_acceptance=catalog()['batches'][rec['batch_id']]['controller_REAL_acceptance']))
 prepared={};receipts={};before={}
 with isolated():
  for q,rec,h in valid:
   bid=rec['batch_id']
   if bid in prepared:continue
   declared=context_factory.describe(bid)
   if canonical(declared)!=canonical(h):raise ValueError('FACTORY_HEADER_NOT_EXACT_SCOPE_MANIFEST')
   before[bid]=context_factory.fingerprint(bid);prepared[bid]=context_factory.prepare(bid);receipts[bid]=dict(prepare_calls=1,input_fingerprint_before=before[bid],prepared_context_hash=h['prepared_context_hash'])
  for q,rec,h in valid:
   try:native=family_adapters.calculate(rec['batch_id'],q,prepared[rec['batch_id']],m)
   except (ValueError,TypeError,KeyError,ArithmeticError)as e:
    rows.extend(rejected(q,rec,m,h,'CALCULATE:'+type(e).__name__+':'+str(e),'HELD'));decisions.append(dict(source_id=q['source_id'],state='HELD_COMPONENT_ERROR',error=repr(e)));continue
   keys=set()
   for r in native:
    component=r.get('component_id',q['components'][0]);z=normalize(q,rec,r,m,h,component);key=z['security_id'],component
    if key in keys or key not in rows_expected(q):raise ValueError('DUPLICATE_OR_EXTRA_COMPONENT_KEY')
    keys.add(key);rows.append(z)
   for s,c in rows_expected(q)-keys:rows.append(normalize(q,rec,dict(security_id=s,raw=None,status='HELD',reason='MISSING_EXPECTED_COMPONENT_KEY'),m,h,c))
  for bid,receipt in receipts.items():
   after=context_factory.fingerprint(bid);receipt['input_fingerprint_after']=after
   if before[bid]!=after:raise ValueError('SUPPLIED_INPUT_MUTATED')
 return rows,dict(version=VERSION,origin=m['origin'],operation='CALCULATE_NOT_RESULT_QUERY',expected_keys=sum(len(rows_expected(q))for q in requests),actual_keys=len(rows),states=dict(Counter(r['state']for r in rows)),preflight=decisions,prepared=receipts,public_metadata_read_bytes=sum(r['bytes']for r in READS),actual_REAL_execution=m['origin']=='REAL',global_REAL_accepted_snapshot=526,pending_standalone=['BETA1'],new_math=0,effects=0)

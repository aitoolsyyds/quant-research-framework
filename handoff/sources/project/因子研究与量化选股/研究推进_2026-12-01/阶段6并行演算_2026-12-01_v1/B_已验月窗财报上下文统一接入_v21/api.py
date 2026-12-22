"""Independent ARTIFICIAL supplied lane, existing fixed lane referenced unchanged."""
from pathlib import Path
from datetime import datetime,date
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from fractions import Fraction
from functools import lru_cache
from dataclasses import asdict
from contextlib import contextmanager
import hashlib,importlib.util,json,sys,re,resource
H=Path(__file__).resolve().parent;N=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
VERSION='SUPPLIED_ARTIFICIAL_CONTEXT_V21';PURPOSE='stage6_artificial_numeric_validation';UNIT={'unit':'USD_NATIVE_ISSUER','scale_power10':0,'currency':'USD','entity_scope':'ISSUER'};ACCOUNTING={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCES','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCES'}
def safe(x):
 if isinstance(x,dict):
  if all(type(k)is str for k in x):return {k:safe(v)for k,v in x.items()}
  return {'__typed_key_map__':[[list(k)if isinstance(k,tuple)else k,safe(v)]for k,v in sorted(x.items(),key=lambda kv:str(kv[0]))]}
 if isinstance(x,(list,tuple)):return [safe(v)for v in x]
 if x is None or type(x)in [str,int,float,bool]:return x
 raise ValueError('EXPLICIT_PRIMITIVE_CONTEXT_ONLY')
def canonical(x):return json.dumps(safe(x),ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def checked(ref):
 p=Path(ref['path']);b=p.read_bytes()
 if len(b)!=ref['bytes']or hashlib.sha256(b).hexdigest()!=ref['sha256']:raise ValueError('PINNED_PUBLIC_COMPONENT_DRIFT')
 return p
@contextmanager
def import_scope(aliases=()):
 paths=list(sys.path);old={n:sys.modules.get(n)for n in aliases}
 try:yield
 finally:
  sys.path[:]=paths
  for n,m in old.items():
   if m is None:sys.modules.pop(n,None)
   else:sys.modules[n]=m

def module(name,ref):
 p=checked(ref);sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m)
 if Path(m.__file__).resolve()!=p.resolve():raise ValueError('EXACT_COMPONENT_MODULE_PATH')
 return m

def period(s):
 if type(s)is not str or not re.fullmatch('[0-9]{4}(0[1-9]|1[0-2])',s):raise ValueError('CANONICAL_YYYYMM')
 return date(int(s[:4]),int(s[4:]),1)
def aware(s):
 if type(s)is not str:raise ValueError('AWARE_SIGNAL_REQUIRED')
 d=datetime.fromisoformat(s)
 if d.tzinfo is None or d.utcoffset()is None:raise ValueError('AWARE_SIGNAL_REQUIRED')
 return d
class Registry:
 def __init__(self):self.data=json.loads((H/'supplied_bindings.json').read_text())
 def call(self,source_id,*,request_id,security_id,period_id,signal_at,source_version,project_version,input_basis,parameters,roles,purpose=PURPOSE):
  return dict(request_id=request_id,source_id=source_id,security_id=security_id,period_id=period_id,signal_at=signal_at,source_version=source_version,project_version=project_version,input_basis=input_basis,parameters=parameters,roles=roles,purpose=purpose)
 def resolve(self,call):
  sid=call['source_id']
  if sid in self.data['held_sources']:raise ValueError('HELD_CORE_SOURCE_NOT_ADMITTED')
  if sid not in self.data['records']:raise ValueError('OUTSIDE_210_SUPPLIED_SOURCES_USE_EXISTING_LANE')
  r=self.data['records'][sid]
  for key in ['source_version','project_version','input_basis','parameters','roles']:
   if canonical(call[key])!=canonical(r[key]):raise ValueError('EXACT_SUPPLIED_'+key.upper())
  if call['purpose']!=PURPOSE:raise ValueError('ARTIFICIAL_NUMERIC_PURPOSE_ONLY')
  return r
 def fixed_reference_entry(self):return self.data['fixed_entry']

def qualify(record,call,meta):
 sid=call['security_id']
 if type(sid)is not str or not sid.startswith('ARTIFICIAL:')or len(sid)==11:raise ValueError('ARTIFICIAL_ENTITY_ONLY')
 family=record['family']
 if family=='MONTHLY':
  m=meta['monthly']
  if m.get('unit')!='DECIMAL_RETURN'or m.get('basis')!='DECIMAL_RETURN'or m.get('frequency')!='MONTHLY_CALENDAR':raise ValueError('EXACT_MONTHLY_RETURN_UNIT_BASIS')
  if sid not in m['origins']:raise ValueError('UNDECLARED_MONTHLY_ORIGIN')
 elif family=='DAILY_P':
  m=meta['daily_P']
  if m.get('unit')!='USD_PER_SHARE'or m.get('basis')!='ALREADY_SPLIT_ADJUSTED_P'or m.get('frequency')!='DAILY_P_OBSERVATIONS'or m.get('already_adjusted')is not True:raise ValueError('DAILY_ADJUSTED_P_NO_SECOND_ADJUSTMENT')
  if sid not in m['identities']:raise ValueError('UNDECLARED_DAILY_ENTITY')
 else:
  m=meta['fiscal'];ident=m['identities'].get(sid)
  if not ident or not ident.get('issuer_id','').startswith('ARTIFICIAL:')or ident.get('currency')!='USD'or ident.get('entity_scope')!='ISSUER':raise ValueError('EXACT_ARTIFICIAL_ISSUER_USD_SCOPE')
  if canonical(m.get('accounting_basis'))!=canonical(ACCOUNTING):raise ValueError('ARY_ARQ_DISCRETE_NOT_ART_OR_MR')
  for f in record['required_fields']:
   if canonical(m['field_units'].get(f))!=canonical(UNIT):raise ValueError('FIELD_UNIT_SCOPE_SCALE:'+f)

def source_modules(bindings):
 modules={}
 for group,refs in bindings['groups'].items():
  for key in ['specs','contract','public_dependency_manifest','controller_acceptance']:checked(refs[key])
  for ref in json.loads(Path(refs['public_dependency_manifest']['path']).read_text())['files']:checked(ref)
  modules[group]=module('_B21_exact_'+group,refs['entry'])
 return modules

@lru_cache(maxsize=1)
def feature_type():
 ref=json.loads((H/'supplied_bindings.json').read_text())['fixed_entry'];active=module('_B21_frozen_fixed_api_reference',ref)
 dep=module('_B21_exact_B19_type_provider',dict(path=str(N/'B_阶段6统一调用_v19/frozen_dependencies.py'),**{k:v for k,v in json.loads((H/'type_provider_pin.json').read_text()).items()if k!='path'}));return dep.get_api().types().FeatureRow

def make_feature(call,record,result,input_hash):
 for field,expected in [('source_id',call['source_id']),('source_version',record['source_version']),('project_version',record['project_version']),('security_id',call['security_id']),('period_id',call['period_id'])]:
  if field in result and result[field]!=expected:raise ValueError('COMPONENT_OUTPUT_BINDING_MISMATCH:'+field)
 state=result['state'];exact=result.get('raw_exact');value=result.get('raw_value')if exact is None else None
 if record['value_kind']=='decimal':
  if exact is not None:
   f=Fraction(exact)
   with localcontext()as ctx:ctx.prec=80;ctx.rounding=ROUND_HALF_EVEN;value=Decimal(f.numerator)/Decimal(f.denominator)
  else:value=None
 if state=='FINITE'and value is None:raise ValueError('FINITE_COMPONENT_WITHOUT_RAW_VALUE')
 latest=result.get('latest_input_available_at')
 if value is not None and latest is not None and aware(latest)>aware(call['signal_at']):raise ValueError('FINITE_OUTPUT_AFTER_SIGNAL')
 return feature_type()(call['source_id'],record['project_version'],record['source_version'],result.get('context_version',record['context_version']),'ARTIFICIAL_SUPPLIED_COMPONENT_ONLY',hashlib.sha256(canonical(record['parameters']).encode()).hexdigest(),input_hash,call['source_id'].split(':')[-1],call['security_id'],call['period_id'],'YYYYMM',call['signal_at'],latest,result.get('clock_basis','EXPLICIT_ARTIFICIAL_CONTEXT'),'ARTIFICIAL_ASSUMED_SOURCE_CONTEXT_ONLY',value,record['value_kind'],record['unit'],state,()if not result.get('reason')else(result['reason'],),'supplied:'+record['route_id']+':'+call['request_id'],None)

def calculate_supplied(calls,*,context_meta,load_payload):
 r=Registry();expected_keys={'request_id','source_id','security_id','period_id','signal_at','source_version','project_version','input_basis','parameters','roles','purpose'}
 if context_meta.get('version')!=VERSION or context_meta.get('origin')!='ARTIFICIAL':raise ValueError('SUPPLIED_ARTIFICIAL_ONLY_REAL_NOT_ADMITTED')
 if not calls or len(calls)>1024 or any(set(c)!=expected_keys for c in calls):raise ValueError('EXACT_SUPPLIED_CALL_SCHEMA')
 ids=[c['request_id']for c in calls]
 if any(type(x)is not str or not x for x in ids)or len(ids)!=len(set(ids)):raise ValueError('UNIQUE_REQUEST_IDS')
 for c in calls:
  target=period(c['period_id']);signal=aware(c['signal_at'])
  if (signal.year,signal.month)<(target.year,target.month):raise ValueError('FUTURE_OBSERVATION_PERIOD')
 decisions=[];good=[];results={}
 for i,c in enumerate(calls):
  try:record=r.resolve(c);qualify(record,c,context_meta)
  except (ValueError,KeyError,TypeError)as e:
   record=r.data['records'].get(c['source_id']);results[i]=dict(state='REJECTED',reason=str(e),raw_value=None,raw_exact=None,latest_input_available_at=None,origin='ARTIFICIAL');decisions.append(dict(request_id=c['request_id'],allowed=False,reason=str(e),before_loader=True));continue
  good.append((i,c,record));decisions.append(dict(request_id=c['request_id'],allowed=True,before_loader=True))
 receipt=dict(version=VERSION,origin='ARTIFICIAL',payload_loader_calls=0,preflight=decisions,REAL_body_reads=0,real_Stage5_called=False,new_math_coverage=0,effects=0)
 if not good:
  fingerprint=hashlib.sha256(canonical(context_meta).encode()).hexdigest();rejected=[]
  for i,out in results.items():
   record=r.data['records'].get(calls[i]['source_id'])
   if record:rejected.append(make_feature(calls[i],record,out,fingerprint))
  return rejected,dict(receipt,rejected_requests=[dict(request_id=calls[i]['request_id'],**out)for i,out in results.items()],all_rejected=True,input_manifest_basis='METADATA_ONLY_NO_PAYLOAD')
 with import_scope():modules=source_modules(r.data)
 payload=load_payload();receipt['payload_loader_calls']=1
 if type(payload)is not dict or set(payload)!={'monthly_rows','high52_rows','fiscal_facts'}or any(type(v)is not list for v in payload.values()):raise ValueError('EXACT_ARTIFICIAL_PAYLOAD_CONTAINERS')
 rows=sum(len(v)for v in payload.values());body=canonical(payload).encode();meta=canonical(context_meta).encode()
 if rows>4096 or len(body)>1048576:raise ValueError('ARTIFICIAL_SHARED_PAYLOAD_4096ROW_1MIB_CAP')
 fingerprint=hashlib.sha256(meta+b'\n'+body).hexdigest();prepared={};component_results={};monthly={};daily={};fiscal={};per_entity_failures={}
 # One instance for each artificial security/family, shared across calls and scoring clocks.
 for sid in sorted({c['security_id']for _,c,_ in good}):
  entries=[x for x in good if x[1]['security_id']==sid]
  if any(rec['family']=='MONTHLY'for _,_,rec in entries):
   try:
    m=context_meta['monthly'];local=[x for x in payload['monthly_rows']if x['security_id']==sid]
    if any(not m['range'][0]<=x['month']<=m['range'][1]for x in local):raise ValueError('MONTHLY_DECLARED_INPUT_RANGE')
    monthly[sid]=modules['MONTH48'].MonthlyContext(local,{sid:m['origins'][sid]})
   except (ValueError,TypeError,KeyError)as e:per_entity_failures[sid,'MONTHLY']=str(e)
  if any(rec['family']=='DAILY_P'for _,_,rec in entries):
   try:
    m=context_meta['daily_P'];local=[x for x in payload['high52_rows']if x['security_id']==sid]
    if any(not m['range'][0]<=x['date']<=m['range'][1]for x in local):raise ValueError('DAILY_P_DECLARED_INPUT_RANGE')
    daily[sid]=modules['MONTH48'].DailyPContext(local)
   except (ValueError,TypeError,KeyError)as e:per_entity_failures[sid,'DAILY_P']=str(e)
  ff=[rec for _,_,rec in entries if rec['group']=='FISCAL155']
  if ff:
   fields=sorted({f for rec in ff for f in rec['context_fields']});operands={f for rec in ff for f in rec['required_fields']};m=context_meta['fiscal']
   try:
    local=[dict(x,values={f:x['values'][f]if f in operands else None for f in fields},quality={f:x['quality'][f]if f in operands else'CACHE_GAP'for f in fields})for x in payload['fiscal_facts']if x['security_id']==sid]
    if any(not m['report_range'][0]<=x['reportperiod']<=m['report_range'][1]for x in local):raise ValueError('FISCAL_DECLARED_INPUT_RANGE')
    fiscal[sid]=modules['FISCAL155'].FiscalContext(local,identities={sid:m['identities'][sid]},report_catalog=m['report_catalog'],field_units={f:dict(UNIT)for f in fields},model_clocks=m['model_clocks'])
   except (ValueError,TypeError,KeyError)as e:per_entity_failures[sid,'FISCAL155']=str(e)
 for i,c,record in good:
  if record['group']=='SIGNED7':continue
  sid=c['security_id'];family=record['family'];fail=per_entity_failures.get((sid,'FISCAL155'if record['group']=='FISCAL155'else family))
  if fail:result=dict(state='REJECTED',reason='LOCAL_CONTEXT_SCHEMA:'+fail,raw_value=None,raw_exact=None,latest_input_available_at=None,origin='ARTIFICIAL')
  else:
   try:
    with import_scope():
     if family=='MONTHLY':result=monthly[sid].calculate(c['source_id'],sid,c['period_id'][:4]+'-'+c['period_id'][4:],c['signal_at'])
     elif family=='DAILY_P':result=daily[sid].calculate(sid,c['period_id'][:4]+'-'+c['period_id'][4:],c['signal_at'])
     else:result=fiscal[sid].calculate(c['source_id'],sid,c['period_id'],c['signal_at'])
   except (ValueError,KeyError,TypeError)as e:result=dict(state='REJECTED',reason='COMPONENT_CONTEXT:'+str(e),raw_value=None,raw_exact=None,latest_input_available_at=None,origin='ARTIFICIAL')
  results[i]=result
 signed=[(i,c,rec)for i,c,rec in good if rec['group']=='SIGNED7']
 if signed:
  m=context_meta['fiscal'];component=modules['SIGNED7'];requests=[component.request(c['request_id'],c['source_id'],c['security_id'],c['period_id'],c['signal_at'])for _,c,_ in signed]
  with import_scope():out,signed_receipt=component.calculate_batch(requests,dict(m,origin='ARTIFICIAL'),lambda:payload['fiscal_facts'])
  for (i,_,_),answer in zip(signed,out):results[i]=answer
  receipt['signed_component_receipt']=signed_receipt
 assert len(results)==len(calls)
 features=[];diagnostics=[]
 for i,c in enumerate(calls):
  record=r.data['records'].get(c['source_id']);out=results[i];diagnostics.append(dict(request_id=c['request_id'],component_result=out))
  if record:features.append(make_feature(c,record,out,fingerprint))
  else:receipt.setdefault('unbound_rejected_requests',[]).append(dict(request_id=c['request_id'],**out))
 keys=[(x.source_id,x.security_id,x.period_id,x.evidence_ref)for x in features]
 if len(keys)!=len(set(keys)):raise ValueError('DUPLICATE_OUTPUT_KEYS')
 receipt.update(payload_rows=rows,payload_bytes=len(body),metadata_bytes=len(meta),logical_input_manifest_hash=fingerprint,outputs=len(features),component_diagnostics=diagnostics,fiscal_prepared={sid:dict(asof_selections=len(ctx.selections),fields=len(ctx.fields))for sid,ctx in fiscal.items()},RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 return features,receipt

"""Same unified API: immutable legacy backends + shared prepared-bar extension."""
from pathlib import Path
from collections import defaultdict
import importlib.util,json,subprocess,sys
from decimal import Decimal
H=Path(__file__).resolve().parent;PROJECT=H.parents[3];FROZEN=H.parent/'B_阶段6统一调用_v3'
s=importlib.util.spec_from_file_location('_immutable_fixed518_registry_API',FROZEN/'api.py');base=importlib.util.module_from_spec(s);s.loader.exec_module(base)
canonical=base.canonical;checked=base.checked;types=base.types
class Registry(base.Registry):
 def __init__(self,path=H/'registry.json'):super().__init__(path)
 def call(self,source_id,**kwargs):
  record=self.data['records'].get(source_id)
  if record and record.get('execution_state')=='NEW_MATH_ACCEPTED_ADAPTER_PENDING':raise NotImplementedError('MATH_ACCEPTED_NAMED_PROJECT_ADAPTER_PENDING')
  return super().call(source_id,**kwargs)

def calculate_batch(calls,*,scope=None,input_manifest=None,execution=None,registry=None):
 r=registry or Registry()
 if scope is not None and scope.get('version')=='REAL_NEW8_FIXED_A25_V1':
  from new8_real_dispatch import calculate_real
  return calculate_real(calls,scope,execution,registry=r)
 if scope is not None and scope.get('version')=='ARTIFICIAL_EIGHT_COMPONENTS_V2':
  from new8_dispatch import calculate_artificial_components
  return calculate_artificial_components(calls,scope,input_manifest,execution,registry=r)
 if scope is None:return _calculate_fixed_current(calls,registry=r)
 if scope is not None and scope.get('version')=='ARTIFICIAL_TECHNICAL_BARS_V2':
  from prepared_technical import calculate_technical_scope
  return calculate_technical_scope(calls,scope,input_manifest,execution,registry=r)
 # Exact immutable compute releases, not stored answers. Separate process avoids module alias mixing.
 if scope is None:release=FROZEN
 elif(scope.get('version'),scope.get('origin'))==('ARTIFICIAL_SCOPED_CONTEXT_V1','ARTIFICIAL'):release=H.parent/'B_阶段6统一调用_v7'
 elif scope.get('origin')=='REAL':
  release=H.parent/'B_阶段6统一调用_v8_1';contract=json.loads((release/'real_contract.json').read_text())
  if canonical(scope)!=canonical(contract['scope']):raise ValueError('UNAPPROVED_REAL_SCOPE')
 else:raise ValueError('UNKNOWN_SCOPE_VERSION_OR_ORIGIN')
 for call in calls:
  clean=r.call(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']})
  if clean!=call:raise ValueError('EXACT_CALL_REQUIRED')
 request=dict(release=str(release),registry=str(r.path),calls=calls,scope=scope,input_manifest=input_manifest,execution=execution)
 p=subprocess.run([str(PROJECT/'.venv-qlib/bin/python'),'-B',str(H/'legacy_worker.py')],input=json.dumps(request),capture_output=True,text=True,cwd=PROJECT)
 if p.returncode:raise RuntimeError('IMMUTABLE_BACKEND_FAILED:'+p.stderr[-3000:])
 result=json.loads(p.stdout);rows=[]
 for x in result['rows']:
  if x['value_kind']=='decimal'and x['raw_value']is not None:x['raw_value']=Decimal(x['raw_value'])
  x['reason_codes']=tuple(x['reason_codes']);rows.append(types().FeatureRow(**x))
 return rows,result['receipts']

def calculate(call,*,registry=None):return calculate_batch([call],registry=registry)[0]


def _calculate_fixed_current(calls,*,registry=None):
 """One native worker per component GROUP, not per source/security/output row."""
 registry=registry or Registry();groups=defaultdict(list);seen=set()
 for call in calls:
  if set(call)!={'source_id','source_version','route_id','project_version','input_basis','parameters','variant_key','purpose'}:raise ValueError('EXACT_CALL_FIELDS_REQUIRED')
  # Revalidate caller input, including purpose. Never trust a returned/mutated route dict.
  clean=registry.call(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']})
  if clean['route_id']!=call['route_id']:raise ValueError('ROUTE_BINDING_MISMATCH')
  if clean['route_id']in seen:raise ValueError('DUPLICATE_EXACT_CALL')
  seen.add(clean['route_id'])
  route=next(r for r in registry.routes(call['source_id'])if r['route_id']==call['route_id']);groups[route['group']].append(clean)
 rows=[];receipts=[]
 for group,items in groups.items():
  command=[str(PROJECT/'.venv-qlib/bin/python'),'-B',str(H/'worker.py')]
  result=subprocess.run(command,input=json.dumps(dict(registry=str(registry.path),group=group,calls=items)),text=True,capture_output=True,cwd=PROJECT)
  if result.returncode:raise RuntimeError('COMPONENT_WORKER_FAILED:'+group+':'+result.stderr[-4000:]+result.stdout[-1000:])
  out=json.loads(result.stdout);receipts.append(out['receipt'])
  for r in out['rows']:
   if r['value_kind']=='decimal'and r['raw_value']is not None:r['raw_value']=Decimal(r['raw_value'])
   r['reason_codes']=tuple(r['reason_codes']);rows.append(types().FeatureRow(**r))
 return rows,receipts

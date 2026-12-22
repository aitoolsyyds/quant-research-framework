"""Exact pinned-case calls. No score, label, portfolio or arbitrary runner execution."""
from pathlib import Path
from collections import defaultdict
from decimal import Decimal
import hashlib,importlib.util,json,subprocess,sys
H=Path(__file__).resolve().parent
FROZEN=H.parent/'B_阶段6统一调用_v3'
PROJECT=H.parents[3]
def canonical(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))
def load(p):return json.loads(Path(p).read_text())
def checked(pin):
 p=Path(pin['path']);b=p.read_bytes()
 if ('bytes'in pin and len(b)!=pin['bytes'])or hashlib.sha256(b).hexdigest()!=pin['sha256']:raise ValueError('PIN_CHANGED:'+str(p))
 return p
def types():
 p=H.parent.parent/'阶段6计算正确性验收/C_计算接口复用审查_v1/interface_sketch.py'
 name='_unified_reused_feature_types'
 if name not in sys.modules:
  s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m)
 return sys.modules[name]

class Registry:
 def __init__(self,path=FROZEN/'registry.json'):
  self.path=Path(path);self.data=load(self.path);checked(self.data['coverage_pin'])
  if len(self.data['records'])!=533:raise ValueError('EXACT533_REQUIRED')
 def routes(self,source_id):
  if source_id not in self.data['records']:raise ValueError('EXACT_SOURCE_ID_REQUIRED')
  return self.data['records'][source_id]['routes']
 def resolve(self,source_id,*,source_version,project_version,input_basis,parameters,variant_key=None):
  if source_id not in self.data['records']:raise ValueError('EXACT_SOURCE_ID_REQUIRED')
  record=self.data['records'][source_id]
  if not record['accepted_case']:raise ValueError('HELD_SOURCE_NOT_NUMERIC_ACCEPTED')
  if source_version!=record['source_version']:raise ValueError('SOURCE_VERSION_MISMATCH')
  routes=[r for r in record['routes']if r['project_version']==project_version and r['input_basis']==input_basis and canonical(r['parameters'])==canonical(parameters)and r.get('variant_key')==variant_key]
  if len(routes)!=1:raise ValueError('EXACT_PROJECT_BASIS_PARAMS_VARIANT_REQUIRED')
  r=routes[0]
  for pin in r['root_receipts']:
   p=Path(pin['path'])
   if hashlib.sha256(p.read_bytes()).hexdigest()!=pin['sha256']:raise ValueError('ROOT_ACCEPTANCE_CHANGED')
  return r
 def call(self,source_id,*,source_version,project_version,input_basis,parameters,variant_key=None,purpose='stage6_numeric_validation'):
  if purpose!='stage6_numeric_validation':raise ValueError('NO_EFFECTS_LABELS_SCORES_OR_BACKTEST')
  r=self.resolve(source_id,source_version=source_version,project_version=project_version,input_basis=input_basis,parameters=parameters,variant_key=variant_key)
  if r['kind']=='C81_metadata':raise NotImplementedError('C81_METADATA_RESOLVED_NOT_MATH_EXECUTABLE')
  return dict(source_id=source_id,source_version=source_version,route_id=r['route_id'],project_version=project_version,input_basis=input_basis,parameters=parameters,variant_key=variant_key,purpose=purpose)

def calculate_batch(calls,*,scope=None,input_manifest=None,execution=None,registry=None):
 """One native worker per component GROUP, not per source/security/output row."""
 registry=registry or Registry()
 if any(v is not None for v in [scope,input_manifest,execution]):
  if any(v is None for v in [scope,input_manifest,execution]):raise ValueError('SCOPED_REQUEST_ALL_THREE_REQUIRED')
  if scope.get('origin')=='REAL':
   import os
   for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[name]='2'
  from prepared_adapter import calculate_scoped
  return calculate_scoped(calls,scope,input_manifest,execution,registry=registry)
 groups=defaultdict(list);seen=set()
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

def calculate(call,*,registry=None):return calculate_batch([call],registry=registry)[0]

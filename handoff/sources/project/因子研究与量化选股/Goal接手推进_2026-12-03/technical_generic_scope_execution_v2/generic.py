"""Thin exact-scope bindings over original 2012/44 code; never changes arithmetic."""
from pathlib import Path
import json,hashlib,ast,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;SOURCE=GOAL/'technical_bucket44_remaining_years_v1/2012';INVENTORY=GOAL/'technical_remaining_buckets_scope_v1'
def need(x,why):
 if not x:raise ValueError(why)
def wire(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):
 p=Path(ref['path']);need('dependency_windows' not in p.name,'FORBIDDEN_CONTROL');b=p.read_bytes();need(len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'PIN_DRIFT');return b
def save(p,x):
 with p.open('xb') as f:f.write(wire(x)+b'\n')
 return pin(p)
def release():
 r=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in r['pins']:checked(ref)
 return r

def bound(kind,own):
 need(kind in ['expected','adapter'],'EXACT_MODULE_KIND');source=SOURCE/(kind+'.py');sp=importlib.util.spec_from_file_location('_generic_'+kind,source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
 scope=json.loads((own/'SCOPE_READY.json').read_bytes());m.HERE=own;m.YEAR=scope['year'];m.BUCKET=scope['bucket'];raw=source.read_text()
 names=['main'] if kind=='expected' else ['basis','check']
 m.PARAMETER_CHANGES_BY_FUNCTION={}
 for name in names:
  node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name==name);code=ast.get_source_segment(raw,node)
  substitutions=( [("p.YEAR='2012';p.BUCKET=44;p.END='2012-12-31'","p.YEAR=YEAR;p.BUCKET=BUCKET;p.END=YEAR+'-12-31'"),("year='2012',bucket=44","year=YEAR,bucket=BUCKET")] if kind=='expected' else [("native%64==44","native%64==BUCKET"),("year='2012',bucket=44","year=YEAR,bucket=BUCKET"),("task_id=f'tech265.44.2012.{native}'","task_id=f'tech265.{BUCKET}.{YEAR}.{native}'"),("snapshot='B54_REAL_D74_C89_2012_44_GOAL_V1'","snapshot=f'B54_REAL_D74_C89_{YEAR}_{BUCKET}_GENERIC_V1'")])
  if kind=='expected':substitutions += [("status='FROZEN_INDEPENDENT_PRICE_EXPECTED_2012_BUCKET44'","status=f'FROZEN_INDEPENDENT_PRICE_EXPECTED_{YEAR}_BUCKET{BUCKET}'")]
  if kind=='adapter' and name=='check':substitutions=[("status='2012_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED'","status=f'{YEAR}_BUCKET{BUCKET}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED'")]
  for old,new in substitutions:need(code.count(old)==1,'EXACT_PARAMETER_SITE:'+old);code=code.replace(old,new)
  exec(compile(code,str(source)+':explicit_year_bucket_binding','exec'),vars(m));m.PARAMETER_CHANGES_BY_FUNCTION[name]=substitutions
  if name in ['main','check']:
   label=next(k.value for n in ast.walk(ast.parse(code)) if isinstance(n,ast.Call) for k in n.keywords if k.arg=='status' and isinstance(k.value,ast.JoinedStr));m.PROJECTED_STATUS=eval(compile(ast.Expression(label),str(source)+':metadata_status_only','eval'),vars(m))
 m.PARAMETER_CHANGES=substitutions
 return m

def bind(bucket,year):
 release();plan=json.loads((HERE/'PLAN.json').read_bytes());item=next((x for x in plan['scopes'] if x['bucket']==bucket and x['year']==year),None);need(item is not None,'SCOPE_NOT_IN_960_READY_PLAN');inventory=json.loads(checked(item['inventory_scope']));need(inventory['status']=='READY_METADATA_ONLY' and bucket not in [8,27,30,44],'NOT_READY_SCOPE_FORBIDDEN')
 own=Path(item['write_path']);need(not own.exists(),'FRESH_BINDING_ONLY');carrier=json.loads(checked(item['carrier_binding']));idx=json.loads(checked(inventory['qualification_index']));days=[x['observation_session'] for x in idx['appointments']]
 import numpy as np,io
 with np.load(io.BytesIO(checked(inventory['qualification_array'])),allow_pickle=False) as z:
  ids=z['native'];state=z['state'];need(state.shape==(len(days),21052) and z['date'].tolist()==[a['decision_session'] for a in idx['appointments']],'REAL_QUALIFICATION_AXIS');targets={str(int(ids[j])):[days[i] for i in np.flatnonzero(state[:,j]==1)] for j in np.flatnonzero(ids%64==bucket) if (state[:,j]==1).any()}
 pre=json.loads(checked(inventory['prespecified']));need(hashlib.sha256(wire(targets)).hexdigest()==pre['target_sha256'],'FROZEN_INVENTORY_TARGETS');need(316*sum(map(len,targets.values()))==inventory['keys'],'EXACT_KEYS')
 # No re-selection: literal frozen inventory coordinates remain unchanged.
 own.mkdir(parents=True);targetref=save(own/'TARGETS.json',dict(year=year,bucket=bucket,targets=targets,target_sha256=pre['target_sha256'],component_keys=inventory['keys'],appointments=idx['appointments'],qualification_array=inventory['qualification_array'],qualification_index=inventory['qualification_index'],effects=False));catalog=json.loads((HERE/'CATALOG.json').read_bytes());pre=pre|dict(catalog_components=catalog['pairs'],targets=targetref,component_keys=inventory['keys'],numeric_expected_frozen=False);preref=save(own/'PRESPECIFIED_READY.json',pre)
 scope=inventory|dict(status='GENERIC_METADATA_BOUND_NOT_COMPUTE_RELEASE',component_keys=inventory['keys'],definitions=265,components=316,targets=targetref,prespecified=preref,qual_npz=inventory['qualification_array'],qual_index=inventory['qualification_index'],calendar=carrier['calendar'],native_index=carrier['native_index'],census=carrier['census'],parts=carrier['parts'],input_controls=carrier['input_controls'],prepared_bytes=carrier['prepared_bytes']);save(own/'SCOPE_READY.json',scope)
 (own/'recover.py').write_text(recover_stub())
 refs=json.loads((HERE/'DEPENDENCIES.json').read_bytes())['pins']+[pin(own/x) for x in ['TARGETS.json','PRESPECIFIED_READY.json','SCOPE_READY.json','recover.py']]
 save(own/'EXPECTED_RELEASE.json',dict(status='EXACT_960_PLAN_SCOPE_METADATA_BOUND_BEFORE_QUOTES',pins=refs,efficacy_authorized=False,effects=False));return own


def verify_binding(own):
 scope=json.loads((own/'SCOPE_READY.json').read_bytes());plan=json.loads((HERE/'PLAN.json').read_bytes());item=next(x for x in plan['scopes'] if x['bucket']==scope['bucket'] and x['year']==scope['year']);need(Path(item['write_path'])==own,'EXACT_OWNER_PATH')
 inv=json.loads(checked(item['inventory_scope']));fixed=json.loads(checked(inv['prespecified']));carrier=json.loads(checked(item['carrier_binding']));pre=json.loads((own/'PRESPECIFIED_READY.json').read_bytes());target=json.loads((own/'TARGETS.json').read_bytes())
 need(pre['samples']==fixed['samples'] and pre['target_sha256']==fixed['target_sha256'] and pre['sample_cases']==fixed['sample_cases'],'FROZEN_INVENTORY_COORDINATES_NOT_RESELECTED')
 need(hashlib.sha256(wire(target['targets'])).hexdigest()==fixed['target_sha256'] and scope['component_keys']==inv['keys']==target['component_keys'],'EXACT_INVENTORY_TARGET_BINDING')
 need(scope['targets']==pin(own/'TARGETS.json') and scope['prespecified']==pin(own/'PRESPECIFIED_READY.json'),'OWN_MANIFEST_BINDING')
 for field in ['calendar','native_index','census','parts','input_controls','prepared_bytes']:need(scope[field]==carrier[field],'EXACT_CARRIER_BINDING:'+field)
 need(scope['qual_npz']==inv['qualification_array'] and scope['qual_index']==inv['qualification_index'],'EXACT_QUALIFICATION_BINDING')
 catalog=json.loads((HERE/'CATALOG.json').read_bytes());need(pre['catalog_components']==catalog['pairs'],'EXACT_316_COMPONENT_AXIS')
 for ref in json.loads((own/'EXPECTED_RELEASE.json').read_bytes())['pins']:checked(ref)
 return scope


def recover_stub():
 ref=pin(HERE/'recover.py')
 return """from pathlib import Path
import sys,importlib.util,hashlib,json
ROOT=Path(%r)
REF=%r
source=Path(REF['path']);raw=source.read_bytes()
assert source==ROOT/'recover.py' and source!=Path(__file__).resolve()
assert len(raw)==REF['bytes'] and hashlib.sha256(raw).hexdigest()==REF['sha256'],'EXACT_ENTRY_PIN'
sys.path.insert(0,str(ROOT))
spec=importlib.util.spec_from_file_location('_exact_pinned_generic_recover_entry',source)
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
module.main(Path(__file__).resolve().parent)
""" % (str(HERE),ref)

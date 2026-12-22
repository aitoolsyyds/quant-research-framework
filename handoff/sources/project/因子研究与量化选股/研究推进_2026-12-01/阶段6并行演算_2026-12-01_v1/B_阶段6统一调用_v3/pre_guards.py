"""Split existing signed consumers at their explicit pre-data boundary.
Only two frozen metadata prefixes are reused. No formula or general permission fallback.
"""
from pathlib import Path
import ast,copy,json

def metadata_prefix(path,*,class_name,function_name,boundary,globals):
 tree=ast.parse(Path(path).read_text());body=tree.body
 if class_name:body=next(n for n in body if isinstance(n,ast.ClassDef)and n.name==class_name).body
 node=copy.deepcopy(next(n for n in body if isinstance(n,ast.FunctionDef)and n.name==function_name));prefix=[];found=False
 for n in node.body:
  if boundary(n):found=True;break
  prefix.append(n)
 if not found:raise ValueError('FROZEN_PRE_DATA_BOUNDARY_NOT_FOUND')
 node.body=prefix+[ast.Return(value=ast.Constant(value=None))];ast.fix_missing_locations(node);env=dict(globals);exec(compile(ast.Module(body=[node],type_ignores=[]),str(path),'exec'),env);return env[function_name]

def signed(route,reader,approval,*,module,checked,GUARDS,NUM):
 kind=route['guard_kind'];identity=reader.guard_identity()
 if kind=='SIGNED_PRC_DELTA':
  folder=NUM/'A_剩余18与非close接口_v6';op=module('_original_nominal_prc_metadata',folder/'prc_adapter.py');d=op.D
  boundary=lambda n:isinstance(n,ast.Assign)and isinstance(n.value,ast.Subscript)and isinstance(n.value.value,ast.Name)and n.value.value.id=='D'and isinstance(n.value.slice,ast.Constant)and n.value.slice.value=='input'
  assert route['role_bindings']==[dict(input=d['role'],actual_fields=[d['field']])],'SIGNED_PRC_ROLE_FIELDS'
  validate=metadata_prefix(folder/'prc_adapter.py',class_name=None,function_name='check_request',boundary=boundary,globals=op.__dict__)
  validate(source_id=route['_sid'],role=d['role'],field=d['field'],unit=d['unit'],purpose=d['purpose'],version=route['project_version'],identity={'registry_sha256':identity['registry_sha256'],'stage5_approval_sha256':approval['sha256']},input_path=d['input']['path'])
  GUARDS.append(dict(source_id=route['_sid'],role=d['role'],fields=[d['field']],code='ORIGINAL_SIGNED_NOMINAL_PRC_METADATA_PREFIX',before_body=True,before_cache_content_hash=True));return
 c=json.loads(checked(route['signed_contract']).read_text());folder=Path(route['signed_contract']['path']).parent
 if kind=='SIGNED_PRCHIGH_DELTA':
  assert route['role_bindings']==[dict(input=c['request']['role'],actual_fields=[c['request']['field']])],'SIGNED_PRCHIGH_ROLE_FIELDS'
  op=module('_original_prchigh_metadata',folder/'signed_gate.py');gate=op.SignedGate();request=c['request']
  boundary=lambda n:isinstance(n,ast.For)and isinstance(n.iter,ast.Subscript)and isinstance(n.iter.value,ast.Name)and n.iter.value.id=='c'and isinstance(n.iter.slice,ast.Constant)and n.iter.slice.value=='input_pins'
  validate=metadata_prefix(folder/'signed_gate.py',class_name='SignedGate',function_name='authorize',boundary=boundary,globals=op.__dict__);validate(gate,request,c['receipt']['sha256'])
  assert route['_sid']==request['source_id']and route['_source_version']==request['source_version']and route['project_version']==request['project_version'];assert request['registry_identity']==identity
  original=reader.read_for_use(request['source_id'],request['role'],purpose=request['purpose'],**identity,binding={'fields':[c['original_registered_field']]},stage5_approval=c['stage5_approval']);assert original.allowed
  unchanged=reader.check_use(request['source_id'],request['role'],purpose=request['purpose'],**identity,binding={'fields':[request['field']]},stage5_approval=c['stage5_approval']);assert not unchanged.allowed
  GUARDS.append(dict(source_id=route['_sid'],role=request['role'],fields=[request['field']],code='ORIGINAL_STAGE5_AND_ADOPTED_PRCHIGH_METADATA_SCOPE',before_body=True,before_cache_content_hash=True,original_guard_code=original.code));return
 if kind=='V20_ADOPTED_ROLE_DELTA':
  expected=next(x for x in c['sources']if x['source_id']==route['_sid']);assert route['_source_version']==expected['source_version']and route['project_version']==expected['project_definition_version'];assert route['source_entry']['role_bindings']==expected['role_bindings']
  assert route['role_bindings']==[dict(input=b['input'],actual_fields=b['effective_fields'])for b in expected['role_bindings']],'ADOPTED_ROLE_FIELDS'
  # Ordinary qualification first, before even constructing the provenance/unit delta checker.
  for binding in expected['role_bindings']:
   d=reader.read_for_use(route['_sid'],binding['input'],purpose=c['role_delta_scope']['purpose'],**identity,binding={'fields':binding['registered_fields']},stage5_approval=approval);assert d.allowed
  from v20_guard import check
  check(route,reader,approval,module=module,checked=checked,GUARDS=GUARDS);return
 raise ValueError('UNKNOWN_ADOPTED_DELTA_KIND')

from pathlib import Path
from decimal import Decimal,localcontext
import json,os,hashlib,sys
initial_paths=list(sys.path);initial_api=sys.modules.get('api')
from declared_numeric import CONTRACT,decode_feature,encode_feature,migrate_legacy_payload
from typed_d24_adapter import emit_declared,decode_api_record
from typed_api import deserialize_features
H=Path(__file__).resolve().parent;checks=[];examples=[]
# Nonconstant ARTIFICIAL decimal outputs exercise type handling, not new RD/MeanRank math.
values=['0.12345678901234567890123456789012345678901234567890123456789012345678901234567890','-1.9876543210987654321098765432109876543210987654321098765432109876543210987654321','0','-0',None]
for c in CONTRACT['records']:
 rt=dict(_sid=c['source_id'],_source_version=c['source_version'],project_version=c['project_version'],parameters=c['parameters'],input_basis=c['input_basis'],_input_manifest_sha256='a'*64,route_id=c['route_id']);cfg=dict(version='ARTIFICIAL_DECLARED_TYPE_FIXTURE_V1',period='202012',score_at='2021-01-04T21:00:00+00:00')
 for i,value in enumerate(values):
  wire=emit_declared(rt,cfg,'ARTIFICIAL:'+str(990001+i),value,'SOURCE_NULL'if value is None else'FINITE',component=c['source_id'].split(':')[-1],unit=c['unit']);assert wire['value_kind']=='decimal';text=json.dumps(wire,default=str);loaded=json.loads(text);obj=deserialize_features(json.dumps([loaded]))[0];assert obj.value_kind=='decimal'
  if value is None:assert obj.raw_value is None
  else:assert type(obj.raw_value)is Decimal and obj.raw_value.as_tuple()==Decimal(value).as_tuple()
  assert encode_feature(obj)['raw_value']==value;checks.append(c['source_id'].split(':')[-1]+'_exact_roundtrip_'+str(i));examples.append(wire)
  legacy=dict(wire,value_kind='float');migrated=migrate_legacy_payload(legacy);assert migrated==wire;assert {k:v for k,v in migrated.items()if k!='value_kind'}=={k:v for k,v in legacy.items()if k!='value_kind'};checks.append('explicit_legacy_migration_only_kind_'+str(len(checks)))
base=examples[0]
for name,patch in [('float_kind_decimal_string',dict(value_kind='float')),('float_kind_NULL',dict(value_kind='float',raw_value=None)),('float_under_decimal_tag',dict(raw_value=.123)),('boolean',dict(raw_value=True)),('nonfinite',dict(raw_value='NaN')),('wrong_parameter',dict(parameter_hash='0'*64)),('wrong_route',dict(evidence_ref='unified:wrong')),('wrong_unit',dict(unit_basis='float')),('wrong_project',dict(project_definition_version='OLD'))]:
 try:decode_api_record(dict(base,**patch))
 except ValueError:checks.append('reject_'+name)
 else:raise AssertionError(name)
from republish_types import republish
from unittest.mock import patch
plan=json.loads((H/'type_republication_plan.json').read_text());real=Path(plan['input']['path']);original=Path.read_bytes;opens=[]
def guard(p,*a,**kw):
 if p.resolve()==real.resolve():opens.append(str(p));raise AssertionError('UNAUTHORIZED_DERIVED_OUTPUT_READ')
 return original(p,*a,**kw)
with patch.object(Path,'read_bytes',guard):
 try:republish(dict(path=str(H/'fake_authority.json'),bytes=0,sha256='0'*64),H/'never_created')
 except ValueError:checks.append('no_authority_zero_derived_body_read')
 else:raise AssertionError('fake authority accepted')
assert not opens
assert sys.path==initial_paths and sys.modules.get('api')is initial_api
checks.append('exact_modules_sys_path_and_api_alias_restored')
(H/'public_result.json').write_text(json.dumps(dict(status='PASS_DECLARED_DECIMAL_TWO_ROUTE_ARTIFICIAL_ROUNDTRIP',PID=os.getpid(),checks=checks,artificial_wire_rows=examples,nonconstant_values=True,actual_source_math_runs=0,REAL_body_reads=0,old_frozen_outputs_not_modified=True),ensure_ascii=False,indent=2)+'\n');print('PASS_DECLARED_NUMERIC',len(checks))

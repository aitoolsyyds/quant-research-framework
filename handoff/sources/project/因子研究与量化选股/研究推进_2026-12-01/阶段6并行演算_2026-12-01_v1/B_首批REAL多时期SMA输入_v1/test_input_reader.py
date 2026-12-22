"""REAL input QA read + synthetic metadata refusals; no factor calculations."""
from pathlib import Path
from copy import deepcopy
from unittest.mock import patch
import json,math
import input_reader as reader
H=Path(__file__).resolve().parent;policy_pin=json.loads((H/'real_input_policy_binding.json').read_text());policy=json.loads(Path(policy_pin['path']).read_text());manifest_pin=policy['input_manifest'];packet=json.loads(Path(manifest_pin['path']).read_text())['packet'];checks=[]
# Real local QA read after unchanged source/role guard; not root independent signoff.
table,receipt=reader.read_input(manifest_pin,policy_binding=policy_pin,output_root=H/'local_QA');assert table.num_rows==747 and table['close'].null_count==0
assert sum(math.isnan(v)for v in table['close'].to_pylist())==380
checks.append(dict(test='actual_LOCAL_REAL_input_QA_read_guard_then_packet_hash_decode',status='PASS',receipt=receipt,root_independent_signoff=False))
original=Path.read_bytes;attempts=[];path=Path(packet['path']).resolve()
def watch(p):
 if p.resolve()==path:attempts.append(str(p));raise RuntimeError('PACKET_READ_BEFORE_REJECTION')
 return original(p)
for label,kw in [('factor_purpose',dict(purpose='stage6_numeric_validation')),('unapproved_QA_output',dict(output_root=reader.CTL/'unapproved_REAL_QA_v1')),('wrong_manifest',dict())]:
 binding=deepcopy(manifest_pin)
 if label=='wrong_manifest':binding['sha256']='0'*64
 with patch.object(Path,'read_bytes',watch):
  try:reader.read_input(binding,policy_binding=policy_pin,**kw)
  except ValueError as exc:checks.append(dict(test=label,status='PASS',error=str(exc),packet_reads=len(attempts)))
  else:raise AssertionError('UNEXPECTED_ACCEPT')
 assert not attempts
# Metadata-only authority/path support test; no CTL files written, no REAL packet read.
# This mock is explicitly not an actual controller-issued grant.
qa=reader.CTL/'REAL输入独立QA_人工路径单测_v1';auth=deepcopy(json.loads((H/'controller_QA_root_receipt_template.json').read_text()));auth.update(status='CONTROLLER_AUTHORIZE_REAL_PREPARED_INPUT_QA_ROOTS',approved_input_roots=[str(H),str(qa)],approved_output_roots=[str(qa)]);fixture=H/'SYNTHETIC_ROOT_AUTH_METADATA_FIXTURE.json';fixture.write_text(json.dumps(dict(artifact_kind='ARTIFICIAL_METADATA_FIXTURE_NOT_PERMISSION',payload=auth),ensure_ascii=False,indent=2)+'\n')
fake=H/'root_auth_payload_test_only.json';fake.write_text(json.dumps(auth,ensure_ascii=False));ref=dict(path=str(reader.CTL/'ARTIFICIAL_METADATA_PATH_UNIT_ONLY.json'),bytes=fake.stat().st_size,sha256=reader.sha(fake));original_checked=reader.checked

def checked(binding,*args,**kwargs):
 if binding==ref:return fake
 return original_checked(binding,*args,**kwargs)
relocated=dict(packet,path=str(qa/'copied_same_bytes.parquet'))
with patch.object(reader,'checked',checked),patch.object(Path,'read_bytes',watch):
 reader.authorize_paths(policy_pin,manifest_binding=manifest_pin,root_authorization=ref,packet_override=relocated,output_root=qa/'own_output')
 assert not attempts
checks.append(dict(test='SIMULATED_receipt_explicit_QA_input_output_relocation_support',status='PASS_METADATA_UNIT_ONLY',real_controller_external_call='NOT_YET_OBSERVED',CTL_writes=0,packet_reads=0))
(H/'input_reader_checks.json').write_text(json.dumps(dict(status='PASS_LOCAL_REAL_INPUT_QA_AND_METADATA_UNITS_PENDING_CONTROLLER',checks=checks,original_matrix_reads=0,old64_cachepart_reads=0,factor_outputs=0,external_root_policy_invocation='Ready protocol; controller must issue its own pinned REAL QA root receipt and run independently'),ensure_ascii=False,indent=2)+'\n');print('PASS_INPUT_READER',len(checks))

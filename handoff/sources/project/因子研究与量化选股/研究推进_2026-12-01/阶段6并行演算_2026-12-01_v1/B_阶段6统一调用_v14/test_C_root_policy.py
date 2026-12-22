from pathlib import Path
from unittest.mock import patch
import copy,hashlib,json,os
from api import H,Registry
from prepared_technical import preflight
import approved_roots as roots
T=H/'tests/root_policy';T.mkdir(parents=True,exist_ok=True);checks=[];new=roots.C_INDEPENDENT_PIN;old=roots.BUNDLED_PIN
b=Path(new['path']).read_bytes();assert len(b)==1394 and hashlib.sha256(b).hexdigest()==new['sha256']
c=roots.authorization(dict(root_authorization=new));C=Path(c['input_roots'][0]);assert roots.require_path(C/'new_fixture.parquet',c,'input')==C/'new_fixture.parquet';assert roots.require_path(C/'new_run',c,'output')==C/'new_run';checks.append('EXACT_C_PIN_ACTUAL_INPUT_OUTPUT_PATH_PREFLIGHT_ALLOW')
o=roots.authorization(dict(root_authorization=old));assert roots.require_path(Path(o['input_roots'][0])/'new_fixture.json',o,'input');checks.append('OLD_PIN_OLD_SCOPE_STILL_ALLOW')
for name,path,policy,kind in [('oldpin_Croot',C,o,'input'),('Cpin_sibling',C.parent/'sibling_runtime_v1',c,'input'),('Cpin_Broot',H,c,'output')]:
 try:roots.require_path(path,policy,kind)
 except ValueError:checks.append('REJECT_'+name)
 else:raise AssertionError(name)
for field,value in [('sha256','0'*64),('bytes',1395),('path',str(Path(new['path']).with_name('other_controller.json')))]:
 bad=dict(new);bad[field]=value
 try:roots.authorization(dict(root_authorization=bad))
 except ValueError as e:assert str(e)=='UNRECOGNIZED_ARTIFICIAL_ROOT_AUTHORIZATION_PIN';checks.append('REJECT_WRONG_PIN_'+field)
 else:raise AssertionError(field)
opened=[];original=Path.read_bytes
fake=H/'MUST_NOT_OPEN_PACKET.parquet'
def trap(p):
 if p==fake:opened.append(str(p));raise AssertionError('DATA_OPEN')
 return original(p)
with patch.object(Path,'read_bytes',trap):
 try:preflight([],dict(version='ARTIFICIAL_TECHNICAL_BARS_V2',origin='REAL'),dict(path=str(fake),bytes=1,sha256='0'*64),dict(artifact_root=str(C/'run'),root_authorization=new),Registry())
 except ValueError as e:assert str(e)=='ARTIFICIAL_TECHNICAL_CONTEXT_ONLY';checks.append('REAL_REJECT_BEFORE_DATA_OPEN')
 else:raise AssertionError('REAL_ACCEPTED')
assert not opened
# Existing frozen policy has no additional C pin. No mutation of previous files.
legacy=(H.parent/'B_阶段6统一调用_v7/approved_roots.py').read_text();assert new['sha256']not in legacy and "if pin!=BUNDLED_PIN"in legacy;checks.append('FROZEN_V7_OLD_POLICY_UNCHANGED')
result=dict(status='PASS_EXACT_ADDITIONAL_C_ROOT_PROTOCOL_PATH_AND_REJECTION_CHECKS',PID=os.getpid(),checks=checks,C_authorization=new,actual_policy_module=str(Path(roots.__file__).resolve()),C_directory_files_created_by_B=0,C_payload_reads=0,C_engine_end_to_end='C must generate its own fixture in authorized root; this test proves actual path policy not C numeric run',paid_body_reads=0)
(T/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))

"""Metadata-only explicit root rules, no controller-directory writes or payload reads."""
from pathlib import Path
from copy import deepcopy
import json
from api import H
from approved_roots import authorization,require_path,BUNDLED_PIN
checks=[];qa=Path(json.loads(Path(BUNDLED_PIN['path']).read_text())['input_roots'][1])
p=authorization({'root_authorization':BUNDLED_PIN})
for kind in ['input','output']:
 assert require_path(qa/'independent_case/file.json',p,kind)==qa/'independent_case/file.json';checks.append(dict(test='explicit_QA_'+kind,status='PASS',path=str(qa)))
for label,path,policy in [('default_cannot_access_QA',qa/'input.json',authorization({})),('cannot_approve_whole_project',H.parents[3]/'other/input.json',p),('future_sibling_requires_new_pin',qa.with_name(qa.name.replace('_v1','_v2'))/'input.json',p)]:
 try:require_path(path,policy,'input')
 except ValueError as e:checks.append(dict(test=label,status='PASS',error=str(e)))
 else:raise AssertionError('UNEXPECTED_ACCEPT')
bad=deepcopy(BUNDLED_PIN);bad['sha256']='0'*64
try:authorization({'root_authorization':bad})
except ValueError as e:checks.append(dict(test='wrong_pin',status='PASS',error=str(e)))
else:raise AssertionError('WRONG_PIN_ACCEPT')
f=H/'tests/root_path_symlink_fixture';f.parent.mkdir(exist_ok=True)
if not f.exists():f.symlink_to(H.parent/'B_阶段6统一调用_v5',target_is_directory=True)
try:require_path(f/'input.json',authorization({}),'input')
except ValueError as e:checks.append(dict(test='symlink_not_root_bypass',status='PASS',error=str(e)))
else:raise AssertionError('SYMLINK_BYPASS')
(H/'approved_root_tests.json').write_text(json.dumps(dict(status='PASS',origin='ARTIFICIAL_METADATA_ONLY',checks=checks,controller_directory_writes=0,payload_reads=0,root_authorization=BUNDLED_PIN),ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))

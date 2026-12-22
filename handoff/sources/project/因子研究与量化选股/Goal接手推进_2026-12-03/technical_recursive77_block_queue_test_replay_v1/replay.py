"""Exact frozen tests with fixture module selection corrected; production files unchanged."""
from pathlib import Path
import sys,hashlib,json
H=Path(__file__).resolve().parent;P=H.parent/'technical_recursive77_block_queue_v1';sys.path.insert(0,str(P));import api
ref=api.pin(P/'tests.py');source=(P/'tests.py').read_text();old='  import run\n';new="  run=api.load(api.H/'run.py','_explicit_frozen_current_queue_fixture');assert Path(run.__file__).resolve()==api.H/'run.py'\n";assert source.count(old)==1;source=source.replace(old,new);oldwrite="api.save(api.H/'TEST_RESULT.json',";assert source.count(oldwrite)==1;source=source.replace(oldwrite,'api.save(TEST_OUTPUT,')
for item in api.doc(P/'RELEASE.json')['pins']:api.checked(item)
plan=dict(status='ISOLATED_FIXTURE_IMPORT_TARGET_REPAIR_NOT_PRODUCTION_CODE_CHANGE',frozen_release=api.pin(P/'RELEASE.json'),original_tests=ref,original_failed_test_result=api.pin(P/'TEST_RESULT.json'),patches=['fixture import run -> exact P/run.py unique loader','write TEST_RESULT in this independent directory only'],production_source_unchanged=True)
api.save(H/'REPLAY_PLAN.json',plan)
exec(compile(source,str(P/'tests.py')+':explicit_current_run_fixture_only','exec'),dict(__name__='__main__',__file__=str(P/'tests.py'),TEST_OUTPUT=H/'TEST_RESULT.json'))

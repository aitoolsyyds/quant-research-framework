"""Repair fixture module selection and canonical temporary-root setup only; frozen producer untouched."""
from pathlib import Path
import sys,json
H=Path(__file__).resolve().parent;P=H.parent/'technical_recursive77_block_queue_v1';sys.path.insert(0,str(P));import api
source=(P/'tests.py').read_text();changes=[('  import run\n',"  run=api.load(api.H/'run.py','_explicit_frozen_current_queue_fixture_v2');assert Path(run.__file__).resolve()==api.H/'run.py'\n"),("block=Path(t)/'block_fixture';","block=Path(t).resolve()/'block_fixture';"),("api.save(api.H/'TEST_RESULT.json',",'api.save(TEST_OUTPUT,')]
for old,new in changes:assert source.count(old)==1;source=source.replace(old,new)
for item in api.doc(P/'RELEASE.json')['pins']:api.checked(item)
api.save(H/'REPLAY_PLAN.json',dict(status='FIXTURE_ONLY_MODULE_TARGET_AND_CANONICAL_TEMP_ROOT_CORRECTION',release=api.pin(P/'RELEASE.json'),original_tests=api.pin(P/'tests.py'),preserved_original_failure=api.pin(P/'TEST_RESULT.json'),preserved_replay1_failure=api.pin(H.parent/'technical_recursive77_block_queue_test_replay_v1/TEST_RESULT.json'),production_files_changed=False,guards_relaxed=False))
exec(compile(source,str(P/'tests.py')+':exact_run_and_canonical_fixture_root','exec'),dict(__name__='__main__',__file__=str(P/'tests.py'),TEST_OUTPUT=H/'TEST_RESULT.json'))

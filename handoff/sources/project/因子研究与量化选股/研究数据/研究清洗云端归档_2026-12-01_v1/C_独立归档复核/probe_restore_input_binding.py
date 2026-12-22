"""Artificial negative test of D stage() input integrity only; no paid files."""
from pathlib import Path
import hashlib, importlib.util, json, tempfile, sys
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
source=HERE.parent/'D_数据库恢复准备/restore.py'
before=hashlib.sha256(source.read_bytes()).hexdigest()
spec=importlib.util.spec_from_file_location('D_restore_readonly_review',source)
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
with tempfile.TemporaryDirectory(prefix='input_integrity_fixture_',dir=HERE) as d:
    root=Path(d);src=root/'fixture.json';runtime=root/'runtime';runtime.mkdir()
    expected=b'{"x":1}\n';actual=b'{"x":2}\n';assert len(actual)==len(expected)
    src.write_bytes(actual)
    entry={'source':str(src),'relative':'fixture.json','bytes':len(expected),'mtime_ns':src.stat().st_mtime_ns,'sha256':hashlib.sha256(expected).hexdigest()}
    try:
        m.stage([entry],runtime,None,'fixture_old_root',True)
        accepted=(runtime/'fixture.json').read_bytes()==actual
        error=None
    except Exception as ex:accepted=False;error=repr(ex)
assert hashlib.sha256(source.read_bytes()).hexdigest()==before
r={'status':'OBSERVED_STAGE_ACCEPTS_SAME_SIZE_WRONG_HASH' if accepted else 'STAGE_REJECTS_WRONG_HASH','fixture_only':True,'source_module_sha256':before,'actual_accepted':accepted,'error':error,'evidence':'stage checks is_file/bytes but does not compare known sha; main() has no verified-extraction gate before metadata rehash/rebind in this version.','impact':'Actual local proof uses already signed local data; that local query can be evaluated separately. Extracted-package recovery integrity requires verified package/extraction input or checking known small metadata hashes before deriving new bindings. No GB second hash required.','recommendation':'Verify small metadata/code/DB digests against signed manifest before migration; require explicit verified archive/extraction receipt for large payloads. Do not claim cloud corruption detection from size-only stage.','paid_data_reads':0}
(HERE/'restore_input_binding_negative.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(r,ensure_ascii=False,indent=2))

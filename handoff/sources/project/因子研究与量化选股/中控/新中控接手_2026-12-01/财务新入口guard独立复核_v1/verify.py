"""Exercise actual new D preflight with no cache hash/body access allowed."""
import hashlib
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究')
ENTRY = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_JKP长变化单季统计算子_v18/run_formulas_guardfirst_v18_1.py'
OUT = Path(__file__).resolve().parent
before = hashlib.sha256(ENTRY.read_bytes()).hexdigest()
wrapper = r'''
import json, pathlib, runpy, sys
entry = pathlib.Path(sys.argv[1])
sys.path.insert(0, str(entry.parent))
import pyarrow.parquet as pq
calls = []
original_bytes = pathlib.Path.read_bytes
def guarded_bytes(path):
    if path.suffix == '.parquet':
        calls.append('parquet_bytes:' + str(path))
        raise AssertionError('CACHE_HASH_ACCESS_DURING_PREFLIGHT')
    return original_bytes(path)
def trap(*args, **kwargs):
    calls.append('parquet_decode')
    raise AssertionError('CACHE_DECODE_DURING_PREFLIGHT')
pathlib.Path.read_bytes = guarded_bytes
pq.read_table = trap
sys.argv = [str(entry)] + sys.argv[2:]
try:
    runpy.run_path(str(entry), run_name='__main__')
except SystemExit as exc:
    assert exc.code == 0 and not calls
    print(json.dumps({'outcome': 'ALLOWED_METADATA_ONLY', 'cache_calls': calls}))
except Exception as exc:
    if type(exc).__name__ != 'GateError' or 'FIELD_NOT_BOUND_TO_ROLE' not in str(exc):
        raise
    assert not calls
    print(json.dumps({'outcome': 'DENIED_REAL_GATE', 'cache_calls': calls, 'reason': str(exc)}))
    raise SystemExit(13)
'''
checks = []
for name, args, expected in [
    ('allowed', ['--guard-only'], 0),
    ('denied', ['--guard-only', '--guard-fixture-bad-field'], 13),
]:
    command = [sys.executable, '-B', '-c', wrapper, str(ENTRY), *args]
    actual = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    assert actual.returncode == expected, (actual.returncode, actual.stdout, actual.stderr)
    checks.append({'case': name, 'exit': actual.returncode, 'stdout': actual.stdout, 'stderr': actual.stderr})
assert hashlib.sha256(ENTRY.read_bytes()).hexdigest() == before
text = ENTRY.read_text()
assert text.index('decision=reader.read_for_use') < text.index("for pin in json.loads((P/'runtime_bindings.json')") < text.index('cache=pq.read_table')
result = {
    'status': 'PASS_NEW_V18_ENTRY_ACTUAL_GUARD_ALLOW_DENY_WITH_ZERO_CACHE_HASH_OR_DECODE',
    'entry': str(ENTRY), 'entry_sha256': before, 'checks': checks,
    'legacy_entry_modified': False,
    'new_entry_real_numeric_rerun': False,
    'scope': 'new entry preflight order only; old numerical cases accepted separately',
}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({'status': result['status'], 'cases': len(checks)}))

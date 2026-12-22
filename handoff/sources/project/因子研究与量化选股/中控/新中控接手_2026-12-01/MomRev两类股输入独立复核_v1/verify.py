"""Validate bounded new packet, quality grid, and independent accepted 2020 cache."""
import csv
import hashlib
import json
import math
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
NUM = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
PACK = NUM / 'A_完整总体与市场余项_v9/two_class_typed_input_v1'
OUT = Path(__file__).resolve().parent

def load(path):
    return json.loads(path.read_text())

def check(ref):
    path = Path(ref['path'])
    data = path.read_bytes()
    assert len(data) == ref['bytes'] and hashlib.sha256(data).hexdigest() == ref['sha256']

manifest = load(PACK / 'input_manifest.json')
for ref in load(PACK / 'READY.json')['files'].values():
    check(ref)
for key in ['output', 'observed_output']:
    check(manifest[key])

# Actual registered purpose guard precedes all parquet body decoding below.
entry = ROOT / '研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
sys.path.insert(0, str(entry))
from reader import Stage5Reader
reader = Stage5Reader()
identity = reader.guard_identity()
approval = ROOT / '中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'
guard = reader.read_for_use(
    'OSAP:2026.10:MomRev', 'ret', purpose='stage6_numeric_validation', **identity,
    binding={'fields': ['stocks.closeadj', 'stocks.date']},
    stage5_approval={'path': str(approval), 'sha256': hashlib.sha256(approval.read_bytes()).hexdigest()},
)
assert guard.allowed

observed = pq.read_table(manifest['observed_output']['path']).to_pylist()
grid = pq.read_table(manifest['output']['path']).to_pylist()
assert len(observed) == 1401 and len(grid) == 1510
assert len({(r['native_security_id'], str(r['date'])) for r in observed}) == 1401
obs = {(r['native_security_id'], str(r['date'])): r for r in observed}
score = datetime.fromisoformat('2021-01-04T21:00:00+00:00')
calendar = NUM / 'A_共享价格计算组_v2/shared_OHLCV_cache_v1/expected_sessions.csv'
with calendar.open() as stream:
    days = [r['session_date'] for r in csv.DictReader(stream) if '2017-11-30' <= r['session_date'] <= '2020-11-30']
assert len(days) == 755
assert {(r['native_security_id'], str(r['session_date'])) for r in grid} == {(pid, day) for pid in [119352, 192918] for day in days}
for r in grid:
    original = obs.get((r['native_security_id'], str(r['session_date'])))
    assert r['published_at'] is None and r['available_at'] is None
    if original is None:
        assert r['input_status'] == 'MISSING_SOURCE_OBSERVATION' and not r['source_observation_present']
        assert all(r[k] is None for k in ['closeadj', 'field_issue_mask', 'parquet_physical_ordinal', 'assumed_available_at'])
        continue
    assert r['input_status'] == 'VALID_OBSERVATION' and r['source_observation_present']
    # G2 carries no per-observation ordinary-share certificate. Do not infer one.
    assert original['ordinary_observation_ready'] is None
    assert original['purpose_closeadj_quality_ready']
    assert original['native_key_state'] in ['EXACT_SNAPSHOT_JOIN', 'EXACT_RECONCILED_SNAPSHOT_CLASS']
    assert math.isfinite(r['closeadj']) and r['closeadj'] > 0 and int(r['field_issue_mask']) & 800 == 0
    assert r['assumed_available_at'].tzinfo and r['assumed_available_at'] <= score
    for key in ['closeadj', 'field_issue_mask', 'parquet_physical_ordinal', 'source_row_group', 'source_row_offset', 'source_file_id', 'source_snapshot_id', 'assumed_available_at']:
        assert r[key] == original[key], key

pool = pq.read_table(PACK.parent / 'decision_202012_20210104_eligible.parquet').to_pylist()
for pid in [119352, 192918]:
    membership = [r for r in pool if int(r['permaticker']) == pid]
    assert len(membership) == 1
    assert membership[0]['eligible'] and not membership[0]['eligibility_unknown']
    assert not membership[0]['strict_known_at_proven']

# Read only two small accepted cache buckets; do not rescan typed source buckets.
columns = ['native_security_id', 'date', 'closeadj', 'field_issue_mask', 'parquet_physical_ordinal', 'assumed_available_at']
old = []
cache = NUM / 'C_全命名空间2020共享行情缓存_v1'
frozen = load(cache / 'delivery_manifest.json')
pins = frozen.get('files', [])
if isinstance(pins, dict):
    pins = list(pins.values())
for bucket in [22, 56]:
    path = cache / f'facts/bucket_{bucket:02d}.parquet'
    refs = [r for r in pins if Path(r['path']) == path]
    assert len(refs) == 1
    check(refs[0])
    old.extend(r for r in pq.read_table(path, columns=columns).to_pylist() if r['native_security_id'] in [119352, 192918] and str(r['date']) <= '2020-11-30')
oldkeys = {(r['native_security_id'], str(r['date'])) for r in old}
newkeys = {k for k in obs if k[1] >= '2020-01-01'}
assert oldkeys == newkeys and oldkeys
for r in old:
    target = obs[r['native_security_id'], str(r['date'])]
    assert all(r[k] == target[k] for k in columns)

io = load(PACK / 'IO_trace.json')
calls = [(r['path'], group) for r in io['scans'] if r['kind'] == 'typed' for group in r['row_groups']]
assert len(calls) == len(set(calls)) == 22
assert sum(r['rows'] for r in io['scans']) == manifest['physical_decoded_rows'] == 1414451
assert sum(r['bytes'] for r in io['reads']) == manifest['actual_source_and_G2_binding_file_read_bytes'] <= 536870912
result = {
    'status': 'PASS_NEW_INPUT_GRID_QUALITY_CLOCK_AND_2020_CACHE_CROSSCHECK',
    'guard_before_decode': True,
    'grid_rows': len(grid), 'observed_rows': len(observed),
    'states': dict(Counter(r['input_status'] for r in grid)),
    'independent_2020_matched_rows': len(old),
    'typed_source_RG_replay': 0,
    'original_raw_reads': 0,
    'source_extraction_unique_RG_calls': len(calls),
    'ordinary_observation_certificate': 'NULL preserved; target-score conditional membership checked separately',
    'not_claimed': ['source absence is IPO date', 'strict historical PIT', 'complete wealth index', 'factor calculation acceptance'],
}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result, ensure_ascii=False))

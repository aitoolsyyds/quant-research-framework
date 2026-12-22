"""Collect a released two-bucket independent-answer delivery without recomputing it."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path.cwd() / '因子研究与量化选股'
NUM = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CTL = ROOT / '中控/新中控接手_2026-12-01'
folder = NUM / sys.argv[1]
destination = CTL / sys.argv[2]
assert folder.parent == NUM and destination.parent == CTL and not destination.exists()
cache = {}


def load(path):
    return json.loads(path.read_text())


def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())


def checked(ref):
    path = Path(ref['path'])
    assert path.is_absolute() and path.resolve() == path and path.is_relative_to(ROOT)
    assert path.name != 'dependency_windows.json'
    if str(path) not in cache:
        cache[str(path)] = pin(path)
    assert all(cache[str(path)][key] == ref[key] for key in ('path', 'bytes', 'sha256'))
    return path


manifest = load(folder / 'delivery_manifest.json')
for ref in manifest['files'] + manifest['linked']:
    checked(ref)
summary = load(folder / 'expectation_summary.json')
native = load(folder / 'native_tool_receipt.json')
terminal = native.get('actual_terminal_tool_receipt') or native['tool_proof'][-1]
assert summary['native_exit'] == native['exit'] == terminal['exit_code'] == 0
assert summary['native_pid'] == native['wrapper_pid']
assert summary['effects'] is False and summary['original_source_opens'] == summary['production_result_opens'] == 0
assert summary['peak_native_children_rss_bytes'] < 2**30
controller_path = checked(summary['controller'])
assert controller_path.parent == CTL
controller = load(controller_path)
assert controller['effects'] is controller['production_released'] is False and controller['parallel_processes'] == 1
releases = {load(checked(ref))['bucket']: ref for ref in controller['releases']}
assert len(releases) == len(summary['buckets']) == 2
assert set(releases) == {item['bucket'] for item in summary['buckets']}
actual_total = 0
formal_total = 0
prepared_total = 0
for item in summary['buckets']:
    assert item['release'] == releases[item['bucket']]
    release = load(checked(item['release']))
    scope = load(checked(release['scope']))
    ready = load(checked(item['expected_ready']))
    assert ready['status'] == 'EXPECTED_READY' and ready['effects'] is False
    assert ready['release_sha256'] == item['release']['sha256'] and ready['scope'] == release['scope']
    assert ready['independent_samples'] == item['sample_keys'] == 23424
    for stage_name in ('input', 'expected', 'readback'):
        stage = item['stages'][stage_name]
        assert stage['exit'] == 0 and stage['resources']['rss'] < release['budgets']['rss']
        stage_receipt = load(checked(stage['receipt']))
        assert stage_receipt['release_sha256'] == item['release']['sha256']
    assert item['stages']['input']['reads']['payload'] == scope['expected_read_bytes']
    for ref in ready['files']:
        checked(ref)
    expected_file = next(ref for ref in ready['files'] if Path(ref['path']).name == 'expected_rows.jsonl.gz')
    required = {tuple(key) for year in scope['years'].values() for key in year['sample']}
    assert len(required) == 23424
    observed = set()
    states = defaultdict(Counter)
    with gzip.open(expected_file['path'], 'rt') as stream:
        for line in stream:
            row = json.loads(line)
            key = tuple(row['key'])
            assert key in required and key not in observed
            observed.add(key)
            states[key[0][:4]][row['state']] += 1
            assert row['origin'] == 'REAL' and row['actual_available_at'] is row['actual_published_at'] is None
            if row['latest_input_available_at'] is not None:
                assert datetime.fromisoformat(row['latest_input_available_at']) <= datetime.fromisoformat(row['signal_available_at'])
    assert observed == required and set(ready['years']) == set(scope['years'])
    for year, annual in ready['years'].items():
        original = scope['years'][year]
        assert annual['full_keys'] == original['full_keys']
        assert annual['full_key_sha256'] == original['full_key_sha256']
        assert annual['sample_keys_sha256'] == original['sample_key_sha256']
        assert annual['sample_keys'] == original['sample_keys'] == 1464
        assert dict(states[year]) == annual['states']
    actual_total += len(observed)
    formal_total += scope['full_structure_keys']
    prepared_total += scope['expected_read_bytes']
assert actual_total == controller['independent_samples'] == summary['totals']['sample_keys']
assert formal_total == controller['full_keys'] == summary['totals']['formal_keys']
assert prepared_total == controller['prepared_once_bytes'] == summary['totals']['prepared_bytes']
receipt = dict(at=datetime.now(timezone.utc).isoformat(),
               status='ACCEPTED_TWO_BUCKET_32_YEAR_PRESPECIFIED_EXPECTATIONS_ONLY',
               keys=actual_total, formal_structure_keys=formal_total, unique_pins=len(cache),
               native_pid=summary['native_pid'], native_pty=summary['native_pty'], native_exit=0,
               ready={str(item['bucket']): item['expected_ready'] for item in summary['buckets']},
               inputs={str(item['bucket']): item['stages']['input']['receipt'] for item in summary['buckets']},
               summary=pin(folder / 'expectation_summary.json'), native=pin(folder / 'native_tool_receipt.json'),
               formula_second_recalculation=False, all_formal_values_computed=False, effects=False)
with destination.open('x') as stream:
    json.dump(receipt, stream, ensure_ascii=False, indent=2)
    stream.write('\n')
with (CTL / '验收记录.jsonl').open('a') as stream:
    stream.write(json.dumps(dict(event='MONTH61_EXPECTATIONS_ROOT_ACCEPTED', receipt=str(destination),
                                samples=actual_total, formal_keys=formal_total, effects=False), ensure_ascii=False) + '\n')
print(json.dumps(dict(receipt=str(destination), samples=actual_total, formal_keys=formal_total, pins=len(cache)), ensure_ascii=False))

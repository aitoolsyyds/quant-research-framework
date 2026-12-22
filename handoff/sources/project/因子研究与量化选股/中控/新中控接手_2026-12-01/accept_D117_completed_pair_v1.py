"""Collect full D117 pair evidence after independent month verification has finished."""
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
import sys

CTL = Path(__file__).resolve().parent
NUM = CTL.parents[1] / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
batch, delivery = map(Path, sys.argv[1:3])
previous, session = map(int, sys.argv[3:5])
terminal_chunk = sys.argv[5]
assert batch.parent == NUM / 'D_财报通用二月批次配置工厂_v117/batches'
assert delivery.parent == NUM and batch.resolve() == batch and delivery.resolve() == delivery
pins = set()

def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())

def checked(ref):
    path = Path(ref['path'])
    assert path.is_absolute() and path.resolve() == path and path.name != 'dependency_windows.json'
    assert pin(path) == ref
    pins.add(str(path))
    return path

ready = json.loads((delivery / 'RESULT_READY.json').read_text())
manifest = json.loads(checked(ready['manifest']).read_text())
assert manifest['effects'] is False
for ref in manifest['members'].values():
    checked(ref)
for key in ('producer_result', 'run_index', 'batch_ledger'):
    checked(manifest[key])
terminal = json.loads((delivery / 'terminal_receipt.json').read_text())
assert terminal['exit'] == 0 and terminal['original_handle_used'] is True
assert (delivery / 'producer_native.exit').read_text().strip() == '0'
readback = json.loads(checked(ready['readback']).read_text())
run = batch / 'real_v1'
attempt = json.loads((run / 'attempt.json').read_text())
assert terminal['pid'] == attempt['pid'] == readback['launch']['pid']
release = json.loads(checked(attempt['release']).read_text())
plan = json.loads(checked(attempt['plan']).read_text())
assert release['status'] == 'ROOT_RELEASED_D117_EXACT_TWO_MONTH_CORRECTNESS_ONLY'
assert release['plan'] == attempt['plan'] and release['periods'] == plan['periods']
assert release['out'] == str(run) and release['effects'] is False
periods = plan['periods']
assert len(periods) == 2 and batch.name == 'b' + '_'.join(periods) + '_v1'
out = CTL / ('D117财报' + '与'.join(periods) + '整批中控限定验收_v1.json')
assert not out.exists(), 'PAIR_ALREADY_ACCEPTED'
qa, commits = {}, []
for period in periods:
    path = CTL / f'D117财报{period}完整池独立算术与时序中控结果_v1.json'
    report = json.loads(path.read_text())
    assert report['status'] == 'PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES'
    assert report['period'] == period and report['independent_cases'] == 2916 and report['difference_count'] == 0
    assert report['keys'] == plan['calculation_plan']['months'][period]['total_keys']
    qa[period] = dict(report=pin(path), keys=report['keys'], finite_exact=report['finite_exact_matches'],
                      finite_tolerance=report['finite_tolerance_matches'])
    files = sorted((run / f'period={period}').glob('bucket=*/commit.json'))
    assert len(files) == 64
    commits.extend(json.loads(path.read_text()) for path in files)
assert sum(x['keys'] for x in commits) == manifest['committed'] == plan['calculation_plan']['month_keys']
events = [json.loads(line) for line in checked(manifest['batch_ledger']).read_text().splitlines()]
expected = {x['path']: x for x in plan['calculation_plan']['prepared']}
starts = [e for e in events if e['event'] == 'PREPARED_STARTED']
returns = [e for e in events if e['event'] == 'PREPARED_RETURNED']
assert Counter(x['path'] for x in starts) == Counter(x['path'] for x in returns) == Counter(expected.keys())
for entry in starts:
    assert entry['bytes'] == expected[entry['path']]['bytes']
for entry in returns:
    ref = expected[entry['path']]
    assert (entry['bytes'], entry['sha256']) == (ref['bytes'], ref['sha256'])
assert len(returns) == release['caps']['prepared_objects']
assert sum(x['bytes'] for x in returns) == release['caps']['prepared_bytes']
assert readback['resource']['peak_rss_bytes'] <= release['caps']['rss_bytes']
assert readback['run_bytes'] <= release['caps']['output_bytes']
assert readback['independent_answer_reads'] == readback['real_inputs_reopened_by_readback'] == 0
progress_path = CTL / '阶段进度百分比_当前.json'
progress = json.loads(progress_path.read_text())
axis = progress['FISCAL162_formal_axis_current']
assert axis['accepted_keys'] == previous
new = [p for p in periods if p not in axis['accepted_periods']]
assert new, 'NO_NEW_MONTHS'
added = sum(qa[p]['keys'] for p in new)
receipt = dict(status='ACCEPTED_BOTH_MONTHS_COMPLETE_STRUCTURE_AND5832_INDEPENDENT_CASES_NATIVE_EXIT0',
    at=datetime.now(timezone.utc).isoformat(), periods=periods, keys=manifest['committed'], qa=qa,
    newly_accepted_periods=new, newly_accepted_keys=added, producer_terminal=terminal,
    latest_root_verifier_session=session, latest_root_verifier_terminal_chunk=terminal_chunk,
    latest_root_verifier_exit=0, manifest=ready['manifest'], verified_control_pins=len(pins),
    prepared_objects=len(returns), prepared_bytes=sum(x['bytes'] for x in returns),
    all_keys_independent_arithmetic=False, strictPIT=False, effects=False)
with out.open('x') as handle:
    json.dump(receipt, handle, ensure_ascii=False, indent=2)
    handle.write('\n')
axis['accepted_keys'] += added
axis['accepted_periods'].extend(new)
axis['percent'] = 100 * axis['accepted_keys'] / axis['planned_keys']
axis['latest_receipt'] = str(out)
axis['scope'] = f'D104 full2010-2025axis; {len(axis["accepted_periods"])} complete months accepted; latest pair nativeexit0; no efficacy or strict PIT'
tmp = progress_path.with_suffix('.tmp')
tmp.write_text(json.dumps(progress, ensure_ascii=False, indent=2) + '\n')
os.replace(tmp, progress_path)
with (CTL / '验收记录.jsonl').open('a') as handle:
    handle.write(json.dumps(dict(event='D117_PAIR_ROOT_ACCEPTED', receipt=pin(out), added_keys=added,
        accepted_keys=axis['accepted_keys'], percent=axis['percent'], effects=False), ensure_ascii=False) + '\n')
print(json.dumps(dict(added=added, accepted=axis['accepted_keys'], percent=axis['percent'], receipt=str(out))))

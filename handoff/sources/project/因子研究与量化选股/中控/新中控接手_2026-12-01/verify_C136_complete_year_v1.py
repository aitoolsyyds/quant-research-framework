"""Read a committed qualification year and independently check axes, clocks and anchors."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import hashlib
import io
import json
import resource
import sys

import numpy as np

ROOT = Path.cwd()
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CTL = ROOT / '因子研究与量化选股/中控/新中控接手_2026-12-01'
CODE = NUM / 'C_技术265全期日资格入口准备_v136'
year, run_name, delivery_name = sys.argv[1:]
run, delivery = Path(run_name), Path(delivery_name)
assert run.parent == CODE and run.resolve() == run and delivery.parent == NUM
out = CTL / f'C136日资格{year}完整年度中控独立复核_v1.json'
assert not out.exists(), 'EXISTING_RESULT_NO_BODY_READ'
pins = {}


def checked(ref):
    p = Path(ref['path'])
    assert p.resolve() == p and p.name != 'dependency_windows.json'
    raw = p.read_bytes()
    assert len(raw) == ref['bytes'] and hashlib.sha256(raw).hexdigest() == ref['sha256']
    pins[str(p)] = {k: ref[k] for k in ('path', 'bytes', 'sha256')}
    return raw


manifest = json.loads((delivery / 'delivery_manifest.json').read_text())
for ref in manifest['members'].values():
    checked(ref)
terminal = json.loads((delivery / 'terminal_readback.json').read_text())
assert terminal['real_exit'] == 0 and (delivery / 'native.exit').read_text().strip() == '0'
ready = json.loads(checked(manifest['linked_producer']['ready']))
assert ready['pid'] == terminal['pid'] and year in ready['year_scope']
release = json.loads(checked(ready['release']))
assert release['out'] == str(run) and release['status'] == 'ROOT_RELEASED_C136_QUALIFICATION_ONLY'
assert ready['effects'] is False and ready['price_calls'] == 0
assert ready['peak_rss'] <= release['caps']['rss_bytes']
assert ready['control_bytes'] <= release['caps']['control_bytes']
assert len(ready['input_reads']) == len({x['path'] for x in ready['input_reads']}) == 6
assert all(x['exact_match'] for x in ready['input_reads'])
assert sum(x['bytes'] for x in ready['input_reads'] if x['category'] == 'prepared') == 1657022
assert {x['path']: x['bytes'] for x in ready['input_reads']} == {
    x['path']: x['bytes'] for x in release['physical_input_pins'].values()}
code_ready = json.loads(checked(release['code_ready']))
plan = json.loads(checked(code_ready['historical_plan']))
public = json.loads(checked(plan['public_axis']))['epochs']
appointments = [x for x in public if x['observation_session'][:4] == year]
assert len(appointments) == plan['year_counts'][year]
ref, = [x for x in ready['commits'] if Path(x['path']).parent.name == year]
commit = json.loads(checked(ref))
assert Path(ref['path']) == run / year / 'COMMIT.json'
index = json.loads(checked(commit['index']))
assert index['appointments'] == appointments and index['approval'] == ready['release']
assert index['actual_available_at'] is index['actual_published_at'] is None
assert index['exact_native_axis_count'] == 21052 and index['strict_known_at_proven'] is False
with np.load(io.BytesIO(checked(commit['array'])), allow_pickle=False) as z:
    arrays = {k: z[k] for k in z.files}
assert len(arrays['native']) == len(np.unique(arrays['native'])) == 21052
assert arrays['state'].shape == (len(appointments), 21052)
assert np.isin(arrays['state'], [0, 1, 2]).all()
for field, digest in index['static_axis_hashes'].items():
    assert hashlib.sha256(arrays[field].tobytes()).hexdigest() == digest

# Load only frozen control code and the bound public calendar; no interval body or prices.
sys.path.insert(0, str(CODE))
import run_years
h, _ = run_years.load_pilot()
b, _, _, _, _, _, _, _, _ = h.setup([])
calendar_pin = release['physical_input_pins']['calendar']
sessions = b.calendar_rows(checked(calendar_pin))
dates = [x['session_date'] for x in sessions]
rank = {d: i for i, d in enumerate(dates)}
consumer = b.consumer()
roster = consumer.PreparedRosterProvider(
    arrays, index, [a['qualification_node'] for a in appointments], sessions,
    origin='REAL', roster_locator=commit['array']['path'], index_locator=commit['index']['path'])
tally = Counter()
for i, task in enumerate(appointments):
    j = rank[task['observation_session']] + 1
    close = datetime.fromisoformat(sessions[j]['close'])
    assert task['decision_session'] == arrays['date'][i] == dates[j] == index['dates'][i]['date']
    assert datetime.fromisoformat(task['qualification_asof_at']) == close
    assert datetime.fromisoformat(task['score_at']) == close + timedelta(seconds=1)
    row = arrays['state'][i]
    counts = {name: int((row == value).sum()) for name, value in index['state_codes'].items()}
    assert counts == {k: index['dates'][i]['counts'].get(k, 0) for k in counts}
    codebook = index['reason_codes_by_decision_date'][task['decision_session']]
    assert sorted(codebook.values()) == list(range(len(codebook)))
    for reason, code in codebook.items():
        state = 2 if reason.startswith('UNKNOWN_') else 1 if reason == 'ELIGIBLE_VENDOR_RECONSTRUCTION' else 0
        assert (row[arrays['reason'][i] == code] == state).all()
    assert np.isin(arrays['reason'][i], list(codebook.values())).all()
    pools = roster.for_node(task['qualification_node'], consumer_asof=task['score_at'])
    assert (len(pools.eligible), len(pools.excluded), len(pools.unknown)) == (
        counts['ELIGIBLE'], counts['EXCLUDED'], counts['UNKNOWN'])
    assert not pools.eligible & pools.excluded and not pools.unknown & (pools.eligible | pools.excluded)
    assert len(pools.eligible | pools.excluded | pools.unknown) == 21052
    roster._partition_cache.clear()  # Bound audit memory; this does not alter the input or production.
    tally.update(counts)
assert dict(tally) == commit['counts'] and sum(tally.values()) == len(appointments) * 21052
assert commit['price_component_slots'] == tally['ELIGIBLE'] * 316
anchors = []
with np.load(io.BytesIO(checked(release['physical_input_pins']['independent_monthly_anchor_bits'])), allow_pickle=False) as z:
    positions = {int(v): i for i, v in enumerate(z['ids'])}
    assert len(positions) == 21052 and set(positions) == set(map(int, arrays['native']))
    order = np.array([positions[int(n)] for n in arrays['native']])
    for i, task in enumerate(appointments):
        if task['observation_session'] not in h.ANCHOR:
            continue
        period, role = h.ANCHOR[task['observation_session']]
        p = list(z['periods']).index(period)
        for name, state in [('eligible', 1), ('unknown', 2)]:
            bits = np.unpackbits(z[f'{role}_{name}'][p], bitorder='little')[:21052][order]
            assert np.array_equal(bits, arrays['state'][i] == state)
        anchors.append(task['observation_session'])
result = dict(status='PASS_FULL_YEAR_AXES_CLOCKS_THREE_STATE_COUNTS_AND_INDEPENDENT_A66_ANCHORS',
    at=datetime.now(timezone.utc).isoformat(), year=year, observations=len(appointments),
    candidate_positions=sum(tally.values()), counts=tally, component_keys=tally['ELIGIBLE'] * 316,
    independent_anchor_dates=anchors, root_pid=__import__('os').getpid(),
    root_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    producer_pid=ready['pid'], producer_exit=0, commit=ref, unique_pins=len(pins),
    all_classifications_independently_reconstructed=False, price_calls=0, strictPIT=False, effects=False)
with out.open('x') as f:
    json.dump(result, f, ensure_ascii=False, indent=2)
    f.write('\n')
print(json.dumps(result, ensure_ascii=False))

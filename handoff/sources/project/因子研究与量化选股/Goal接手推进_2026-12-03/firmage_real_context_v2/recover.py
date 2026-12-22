"""Bounded full-history standalone FirmAge production and independent sample check."""
from pathlib import Path
from datetime import datetime
import json, gzip, hashlib, sys, collections
import numpy as np
import pyarrow.parquet as pq
import real_context as age

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
SCOPE = BASE / 'other4_monthly_preparation_v1'

def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())

def doc(path):
    return json.loads(path.read_bytes())

def save(path, body):
    with path.open('x') as stream:
        json.dump(body, stream, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
        stream.write('\n')
    return pin(path)

phase, task = sys.argv[1:]
assert task == 'firmage.full2010-2025.context_v2'
for ref in doc(HERE / 'RELEASE.json')['pins']:
    assert pin(Path(ref['path'])) == ref
scope = doc(SCOPE / 'SCOPE_READY.json')
metadata = {r['month']: r for r in scope['monthly']}
with np.load(SCOPE / 'MONTHLY_QUALIFICATION.npz', allow_pickle=False) as archive:
    native, months, states = archive['native'].copy(), archive['months'].tolist(), archive['state'].copy()
assert len(native) == 21052 and states.shape == (192, 21052) and int((states == 1).sum()) == 489677
indices = {int(n): i for i, n in enumerate(native)}
if phase == 'compute':
    full = doc(BASE / 'other4_monthly_full_input_collection_v1/FINAL_INPUT_ACCEPTANCE.json')
    reuse = doc(HERE / 'REUSE_202012_READY.json')
    assert pin(Path(reuse['old_values']['path'])) == reuse['old_values']
    old = {r['permaticker']: r for r in doc(Path(reuse['old_values']['path']))}
    assert set(old) == set(map(int, native[states[months.index('202012')] == 1]))
    output = HERE / 'output'
    output.mkdir()
    parts, totals = [], collections.Counter()
    reused_count = mathematical_calls = 0
    for bucket_record in full['records']:
        ready_ref = bucket_record['ready']
        assert pin(Path(ready_ref['path'])) == ready_ref
        ready = doc(Path(ready_ref['path']))
        bucket = bucket_record['bucket']
        ids = sorted(int(n) for n, yes in zip(native, (states == 1).any(axis=0), strict=True)
                     if yes and int(n) % 64 == bucket)
        selected = set(ids)
        rows_by_native = collections.defaultdict(list)
        for kind in ['prefix', 'monthly_extension']:
            ref = ready[kind]
            assert pin(Path(ref['path'])) == ref
            for row in pq.read_table(ref['path'], use_threads=False).to_pylist():
                if row['permaticker'] in selected:
                    rows_by_native[row['permaticker']].append(row)
        records = []
        for n in ids:
            observed = sorted(rows_by_native[n], key=lambda r: r['month'])
            assert len(observed) == len({r['month'] for r in observed})
            pointer, count, origin, bad = 0, 0, None, False
            history_clock = None
            prefix_digest = hashlib.sha256()
            for i, period in enumerate(months):
                month = period[:4] + '-' + period[4:]
                current = None
                while pointer < len(observed) and observed[pointer]['month'] <= month:
                    row = observed[pointer]
                    pointer += 1
                    count += 1
                    if origin is None:
                        origin = row['first_observed_date']
                    clock = age.stamp(row['assumed_available_at'])
                    bad |= (type(row['vendor_observed_month_count']) is not int or
                            row['vendor_observed_month_count'] != count or
                            row['vendor_history_origin'] != origin or clock is None)
                    if clock is not None:
                        history_clock = max(history_clock, clock) if history_clock else clock
                    prefix_digest.update(json.dumps([row['month'], row['endpoint_source_row_id'],
                        count, str(row['first_observed_date']), str(row['assumed_available_at'])],
                        separators=(',', ':')).encode() + b'\n')
                    if row['month'] == month:
                        current = row
                if int(states[i, indices[n]]) != 1:
                    continue
                node = metadata[period]['qualification_node']
                signal = node['asof_at']
                qualification = dict(state=1, known_at=node['known_at_model'])
                coverage_clock = age.stamp(signal)
                if history_clock:
                    coverage_clock = max(coverage_clock, history_clock)
                proof = dict(complete=not bad, unknown_atoms=int(bad),
                    known_at=coverage_clock.isoformat(), observed_count=count,
                    origin=origin, target_absence_proven=current is None)
                old_value = old.get(n) if period == '202012' else None
                result = age.calculate(n, month, signal, qualification, proof, current, reused=old_value)
                assert result is not None
                result.update(period=period, component='value', raw_kind='integer', origin='REAL',
                    qualification_model_at=node['known_at_model'], own_qualification=qualification,
                    observed_prefix_count=count, prefix_complete=not bad,
                    prefix_observation_sha256=prefix_digest.hexdigest(),
                    target_observation='OBSERVED' if current is not None else 'CONFIRMED_NO_OBSERVATION',
                    target_input_ordinal=current['endpoint_source_row_id'] if current else None,
                    input_bundle=ready_ref, output_qualification_row=i,
                    whole_reference_pool_not_a_dependency=True,
                    reused_calculation=reuse['old_values'] if result['reused'] else None,
                    qcut_calls=0, fam_calls=0, efficacy_authorized=False, effects=False)
                totals[result['state']] += 1
                mathematical_calls += result['mathematical_calls']
                reused_count += int(result['reused'])
                records.append(result)
        records.sort(key=lambda r: (r['period'], r['native']))
        path = output / f'bucket_{bucket:02d}.jsonl.gz'
        raw = b''.join((json.dumps(r, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
                        + '\n').encode() for r in records)
        path.write_bytes(gzip.compress(raw, mtime=0))
        parts.append(dict(bucket=bucket, keys=len(records), pin=pin(path)))
    assert sum(totals.values()) == 489677 and reused_count == 2590
    save(output / 'RESULT_READY.json', dict(status='COMPUTED_PENDING_INDEPENDENT_CHECK',
        context_version=age.CONTEXT, source_id=age.SOURCE, project_version=age.PROJECT,
        keys=489677, months=192, parts=parts, states=totals, reused_202012_keys=reused_count,
        standalone_kernel_calls=mathematical_calls, qcut_calls=0, fam_calls=0,
        native_pid=__import__('os').getpid(), efficacy_authorized=False, effects=False))
    print(json.dumps(dict(keys=489677, states=totals, reused_202012_keys=reused_count)))
elif phase == 'check':
    exit = doc(HERE / 'native' / task / 'compute.exit.json')
    made = doc(HERE / 'output/RESULT_READY.json')
    assert exit['native_exit'] == 0 and exit['reason'] is None and exit['pid'] == made['native_pid']
    expected = doc(HERE / 'EXPECTED_CANDIDATE.json')
    assert expected['production_results_opened'] is False and expected['producer_math_imported'] is False
    samples = {tuple(r['key']): r for r in expected['values']}
    seen_samples, seen = set(), set()
    totals, checked = collections.Counter(), 0
    for part in made['parts']:
        ref = part['pin']
        assert pin(Path(ref['path'])) == ref
        keys = 0
        for line in gzip.decompress(Path(ref['path']).read_bytes()).splitlines():
            row = json.loads(line)
            period, n = row['period'], row['native']
            key = (period, n, age.SOURCE, 'value')
            i, j = months.index(period), indices[n]
            assert n % 64 == part['bucket'] and int(states[i, j]) == 1 and key not in seen
            seen.add(key)
            node = metadata[period]['qualification_node']
            assert row['source_id'] == age.SOURCE and row['project_version'] == age.PROJECT
            assert row['source_version'] == age.DECISION['source_version'] and row['context_version'] == age.CONTEXT
            assert row['signal_available_at'] == node['asof_at'] and row['qualification_model_at'] == node['known_at_model']
            assert row['actual_published_at'] is row['actual_available_at'] is None
            assert row['qcut_calls'] == row['fam_calls'] == 0 and not row['efficacy_authorized']
            if row['state'] == 'FINITE':
                assert type(row['value']) is int and row['value'] >= 1
            else:
                assert row['state'] in {'HELD', 'SOURCE_NULL'} and row['value'] is None
            if key in samples:
                sample = samples[key]
                for field in ['state', 'value', 'reason', 'signal_available_at', 'latest_input_available_at']:
                    assert row[field] == sample[field], (key, field, row[field], sample[field])
                seen_samples.add(key)
            totals[row['state']] += 1
            keys += 1
        assert keys == part['keys']
        checked += keys
    assert checked == len(seen) == 489677 and dict(totals) == made['states']
    assert len(seen_samples) == len(samples) == 2304
    save(HERE / 'CHECK_RECEIPT.json', dict(status='PASSED_FULL_KEYS_VERSIONS_STATES_AND2304_INDEPENDENT_CASES',
        keys=checked, months=192, samples=2304, finite_independent_cases=expected['states']['FINITE'],
        null_independent_cases=expected['states']['SOURCE_NULL'], states=totals,
        reused_202012_keys=made['reused_202012_keys'], qcut_calls=0, fam_calls=0,
        all_keys_independent_arithmetic=False, strict_historical_pit=False,
        efficacy_authorized=False, effects=False))
    print(json.dumps(dict(keys=checked, samples=2304, states=totals)))
else:
    raise ValueError(phase)

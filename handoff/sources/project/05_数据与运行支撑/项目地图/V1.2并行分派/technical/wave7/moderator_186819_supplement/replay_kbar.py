"""Recompute the nine project Qlib daily candle formulas on all sealed observation dates."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import file_digest
import json
import math
from pathlib import Path
from struct import pack, unpack

import pyarrow.parquet as pq

OUTPUT = Path(__file__).resolve().parent
RUN = OUTPUT.parent / '2010_03_186819'
NATIVE = '186819'
SOURCE = RUN / 'runs' / NATIVE / NATIVE
FIELDS = ['open', 'high', 'low', 'close']
FORMULAS = {
    'KMID': ('($close-$open)/$open', {'open', 'close'}),
    'KLEN': ('($high-$low)/$open', {'high', 'low', 'open'}),
    'KMID2': ('($close-$open)/($high-$low+1e-12)', set(FIELDS)),
    'KUP': ('($high-Greater($open, $close))/$open', {'high', 'open', 'close'}),
    'KUP2': ('($high-Greater($open, $close))/($high-$low+1e-12)', set(FIELDS)),
    'KLOW': ('(Less($open, $close)-$low)/$open', {'low', 'open', 'close'}),
    'KLOW2': ('(Less($open, $close)-$low)/($high-$low+1e-12)', set(FIELDS)),
    'KSFT': ('(2*$close-$high-$low)/$open', set(FIELDS)),
    'KSFT2': ('(2*$close-$high-$low)/($high-$low+1e-12)', {'close', 'high', 'low'}),
}


def json_read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open('rb') as stream:
        return {'path': str(path), 'bytes': path.stat().st_size,
                'sha256': file_digest(stream, 'sha256').hexdigest()}


def checked(reference):
    path = Path(reference['path'])
    assert path.resolve() == path and pin(path) == reference
    return path


def store(filename, data):
    with (OUTPUT / filename).open('x', encoding='utf-8') as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def candle(row):
    o, h, low, c = (row[k] for k in FIELDS)
    spread = h - low + 1e-12
    return {
        'KMID': (c - o) / o,
        'KLEN': (h - low) / o,
        'KMID2': (c - o) / spread,
        'KUP': (h - max(o, c)) / o,
        'KUP2': (h - max(o, c)) / spread,
        'KLOW': (min(o, c) - low) / o,
        'KLOW2': (min(o, c) - low) / spread,
        'KSFT': (2 * c - h - low) / o,
        'KSFT2': (2 * c - h - low) / spread,
    }


def main():
    readback = json_read(RUN / 'READBACK.json')
    original_expectation = json_read(RUN / 'EXPECTED_READY.json')
    targets = json_read(RUN / 'TARGETS.json')
    dates = targets['targets'][NATIVE]
    source_path = checked(readback['source_frame'])
    ready = json_read(SOURCE / 'READY.json')
    original_plan = pin(RUN / 'PRESPECIFIED_READY.json')
    assert readback['record']['samples'] == 0 and len(dates) == 252
    plan = {'recorded_at': datetime.now(timezone.utc).isoformat(), 'source': pin(source_path),
            'output_scope': f'SHARADAR:{NATIVE}', 'all_dates': dates,
            'formula_contracts': {key: {'expression': value[0], 'fields': sorted(value[1])}
                                  for key, value in FORMULAS.items()},
            'readback': pin(RUN / 'READBACK.json'), 'original_plan': original_plan,
            'approval_scope': 'post-production diagnostic using fixed scope, no official accounting',
            'original_frozen_tolerance': original_expectation['tolerance']}
    store('PLAN.json', plan)

    columns = ['native_security_id', 'date', *FIELDS] + [
        f'{field}_{flag}' for field in FIELDS for flag in ('purpose_quality_ready', 'domain_ready')]
    source = pq.ParquetFile(source_path).read(columns=columns).to_pylist()
    raw = {item['date'].isoformat(): item for item in source}
    assert len(raw) == len(source) and all(raw[day]['native_security_id'] == int(NATIVE) for day in dates)
    independent = {}
    for day in dates:
        row = raw[day]
        assert all(row[key] is not None and row[key] > 0 and row[f'{key}_domain_ready']
                   and row[f'{key}_purpose_quality_ready'] for key in FIELDS), day
        independent[day] = candle(row)

    tolerance = original_expectation['tolerance']
    compare = dict(abs_tol=float(tolerance['abs']), rel_tol=float(tolerance['rel']))
    all_keys, mismatches, tally = set(), [], Counter()
    max_errors = {name: 0.0 for name in FORMULAS}
    for ref in ready['blocks']:
        commit = json_read(checked(ref))
        tables = commit['tables']
        contracts = pq.ParquetFile(checked(tables['contract'])).read(columns=['wire']).to_pylist()
        facts = pq.ParquetFile(checked(tables['facts'])).read(
            columns=['period_id','security_id','source_id','status','raw_tag','raw_bits','contract']).to_pylist()
        for fact in facts:
            source_id = fact['source_id']
            name = source_id.removeprefix('QLIB::')
            if not source_id.startswith('QLIB::') or name not in FORMULAS:
                continue
            day = fact['period_id']
            assert fact['security_id'] == f'SHARADAR:{NATIVE}' and (day, name) not in all_keys
            assert json.loads(contracts[fact['contract']]['wire'])['parameters']['formula'] == FORMULAS[name][0]
            all_keys.add((day, name))
            tally[fact['status']] += 1
            if fact['status'] != 'FINITE' or fact['raw_tag'] != 2:
                mismatches.append({'period': day, 'factor': source_id, 'status': fact['status']})
                continue
            actual, = unpack('>d', pack('>Q', fact['raw_bits']))
            expected = independent[day][name]
            max_errors[name] = max(max_errors[name], abs(actual - expected))
            if not math.isclose(actual, expected, **compare):
                mismatches.append({'period': day, 'factor': source_id, 'produced': actual,
                                   'independent': expected})
    assert all_keys == {(day, name) for day in dates for name in FORMULAS}
    result = {'status': 'PASS_INDEPENDENT_SUPPLEMENT' if not mismatches else 'ISSUES',
              'at': datetime.now(timezone.utc).isoformat(), 'plan': pin(OUTPUT / 'PLAN.json'),
              'checked_keys': len(all_keys), 'status_counts': dict(tally), 'max_absolute_error_by_factor': max_errors,
              'difference_count': len(mismatches), 'differences': mismatches[:25], 'scope': f'SHARADAR:{NATIVE}',
              'formula_count': len(FORMULAS), 'date_count': len(dates),
              'official_preselected_samples_added': 0, 'official_ledger_increment': 0,
              'historical_availability_verified': False}
    store('VERIFICATION.json', result)
    print(json.dumps({key: result[key] for key in ('status','checked_keys','difference_count','max_absolute_error_by_factor')}))
    if mismatches:
        raise SystemExit(2)


if __name__ == '__main__':
    main()

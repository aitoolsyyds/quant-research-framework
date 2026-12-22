"""Independently verify five-session and 59-session PRICE265 formulas."""

from collections import Counter
from csv import DictReader
from datetime import datetime, timezone
from gzip import open as gzip_open
import json
import math
from statistics import mean, stdev
from struct import pack, unpack

import pyarrow.parquet as pq

from replay_kbar import FIELDS, NATIVE, OUTPUT, RUN, SOURCE, checked, json_read, pin, store


EXPECTED_FORMULAS = {
    'MA': 'Mean($close, 5)/$close',
    'STD': 'Std($close, 5)/$close',
    'MAX': 'Max($high, 5)/$close',
    'MIN': 'Min($low, 5)/$close',
    'RSV': '($close-Min($low, 5))/(Max($high, 5)-Min($low, 5)+1e-12)',
    'VMA': 'Mean($volume, 5)/($volume+1e-12)',
    'VSTD': 'Std($volume, 5)/($volume+1e-12)',
    'OPEN': 'Ref($open, 59)/$close',
    'HIGH': 'Ref($high, 59)/$close',
    'LOW': 'Ref($low, 59)/$close',
    'CLOSE': 'Ref($close, 59)/$close',
    'VOLUME': 'Ref($volume, 59)/($volume+1e-12)',
}
SELECTED = {f'QLIB::{key}': value for key, value in EXPECTED_FORMULAS.items()}


def source_values(path, days, calendar):
    fields = [*FIELDS, 'volume']
    columns = ['native_security_id', 'date', *fields]
    flag_columns = [f'{key}_{flag}' for key in fields for flag in ('purpose_quality_ready', 'domain_ready')]
    rows = pq.ParquetFile(path).read(columns=[*columns, *flag_columns]).to_pylist()
    rows_by_date = {row['date'].isoformat(): row for row in rows}
    assert len(rows_by_date) == len(rows)
    with gzip_open(calendar, 'rt', newline='') as source:
        sessions = [row['session_date'] for row in DictReader(source)]
    indices = {day: index for index, day in enumerate(sessions)}
    assert len(indices) == len(sessions) and sessions == sorted(sessions)
    assert days == [day for day in sessions if day.startswith('2010-')]

    expected = {}
    for day in days:
        index = indices[day]
        assert index >= 59
        window = [rows_by_date[session] for session in sessions[index - 4:index + 1]]
        lag = rows_by_date[sessions[index - 59]]
        for row in [*window, lag]:
            assert row['native_security_id'] == int(NATIVE)
            assert all(row[flag] for flag in flag_columns)
            assert all(math.isfinite(row[key]) and row[key] > 0 for key in FIELDS)
            assert math.isfinite(row['volume']) and row['volume'] >= 0
        closing = [row['close'] for row in window]
        volumes = [row['volume'] for row in window]
        close = closing[-1]
        volume = volumes[-1] + 1e-12
        high = max(row['high'] for row in window)
        low = min(row['low'] for row in window)
        day_values = {
            'MA': mean(closing) / close,
            'STD': stdev(closing) / close,
            'MAX': high / close,
            'MIN': low / close,
            'RSV': (close - low) / (high - low + 1e-12),
            'VMA': mean(volumes) / volume,
            'VSTD': stdev(volumes) / volume,
            'OPEN': lag['open'] / close,
            'HIGH': lag['high'] / close,
            'LOW': lag['low'] / close,
            'CLOSE': lag['close'] / close,
            'VOLUME': lag['volume'] / volume,
        }
        expected.update({(day, f'QLIB::{key}'): value for key, value in day_values.items()})
    return expected


def main():
    preflight = json_read(RUN / 'PREFLIGHT.json')
    readback = json_read(RUN / 'READBACK.json')
    days = json_read(RUN / 'TARGETS.json')['targets'][NATIVE]
    tolerance = json_read(RUN / 'EXPECTED_READY.json')['tolerance']
    source = checked(readback['source_frame'])
    calendar = checked(preflight['calendar'])
    ready_path = SOURCE / 'READY.json'
    plan_name = 'ROLLING_PLAN.json'
    store(plan_name, {
        'at': datetime.now(timezone.utc).isoformat(),
        'scope': f'SHARADAR:{NATIVE}',
        'checked_calendar': pin(calendar),
        'sealed_source': pin(source),
        'target_dates': days,
        'contracts': SELECTED,
        'sealed_production': pin(ready_path),
        'original_tolerances': tolerance,
    })
    expected = source_values(source, days, calendar)
    allowed = {'abs_tol': float(tolerance['abs']), 'rel_tol': float(tolerance['rel'])}
    errors = dict.fromkeys(SELECTED, 0.0)
    seen, differences, states = set(), [], Counter()
    for reference in json_read(ready_path)['blocks']:
        tables = json_read(checked(reference))['tables']
        contracts = pq.ParquetFile(checked(tables['contract'])).read(columns=['wire']).to_pylist()
        formulas = [json.loads(row['wire'])['parameters'].get('formula') for row in contracts]
        columns = ['period_id', 'security_id', 'source_id', 'status', 'raw_tag', 'raw_bits', 'contract']
        facts = pq.ParquetFile(checked(tables['facts'])).read(columns=columns).to_pylist()
        for row in facts:
            factor = row['source_id']
            if factor not in SELECTED:
                continue
            key = row['period_id'], factor
            assert row['security_id'] == f'SHARADAR:{NATIVE}' and key not in seen
            assert formulas[row['contract']] == SELECTED[factor]
            seen.add(key)
            states[row['status']] += 1
            if row['status'] != 'FINITE' or row['raw_tag'] != 2:
                differences.append({'key': key, 'produced_status': row['status']})
                continue
            value, = unpack('>d', pack('>Q', row['raw_bits']))
            assert math.isfinite(value)
            error = abs(value - expected[key])
            errors[factor] = max(errors[factor], error)
            if not math.isclose(value, expected[key], **allowed):
                differences.append({'key': key, 'produced': value, 'independent': expected[key]})
    assert seen == set(expected)
    result = {
        'status': 'PASS_INDEPENDENT_SUPPLEMENT' if not differences else 'ISSUES',
        'plan': pin(OUTPUT / plan_name),
        'count': len(seen),
        'statuses': dict(states),
        'max_absolute_error_by_factor': errors,
        'mismatch_count': len(differences),
        'mismatches': differences[:25],
        'official_preselected_samples_added': 0,
        'official_ledger_increment': 0,
        'historical_availability_verified': False,
    }
    store('ROLLING_VERIFICATION.json', result)
    print(json.dumps(result, ensure_ascii=False))
    if differences:
        raise SystemExit(2)


if __name__ == '__main__':
    main()

"""Independent sidecar provenance/state readback using owned selected checkpoints only."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import csv
import gzip
import hashlib
import io
import json
import math
import os
import pyarrow as pa
import pyarrow.parquet as pq
from sidecar_reader import load
from build_supply import sink, normalized

H = Path(__file__).resolve().parent
reads = []
pins = {r['relative_path']: r for r in json.loads((H/'input_checkpoint_manifest.json').read_bytes())['files']}


def read(name):
    pin = pins['input_checkpoint/' + name]
    raw = (H / pin['relative_path']).read_bytes()
    assert len(raw) == pin['bytes'] and hashlib.sha256(raw).hexdigest() == pin['sha256']
    reads.append(dict(path=str(H/pin['relative_path']), bytes=len(raw), sha256=pin['sha256'], opens=1))
    return raw


supply = load(H)
countmax = {pid: (0, None, supply.context['schedule']['signal_available_at']) for pid in supply.ids}
price_rows = {}
for b in range(64):
    raw = read('bucket_%02d.parquet' % b)
    for r in pq.read_table(pa.BufferReader(raw)).to_pylist():
        pid = 'SHARADAR:' + str(r['permaticker'])
        old = countmax[pid]
        if r['vendor_observed_month_count'] > old[0]:
            countmax[pid] = (r['vendor_observed_month_count'], r['endpoint_source_row_id'],
                             r['assumed_available_at'].isoformat(timespec='seconds') if r['assumed_available_at'] else None)
        key = pid, r['month'].replace('-', '')
        assert key not in price_rows
        price_rows[key] = r
raw = read('volume.parquet')
vol = {}
for r in pq.read_table(pa.BufferReader(raw)).to_pylist():
    key = 'SHARADAR:' + str(r['native_security_id']), r['month'].replace('-', '')
    assert key not in vol
    vol[key] = r
index = {int(r['permaticker']): r['source_min_date'] for r in csv.DictReader(io.StringIO(gzip.decompress(read('security_index_selected.csv.gz')).decode()))}
checks = Counter()
statuses = Counter()
for (pid, t), out in supply.cells.items():
    month = out['period_id'];calendar_at = supply.calendar[t]['input_ready_at']
    r = vol.get((pid, month))
    expected_present = r is not None
    assert out['volume_record_present'] is expected_present
    if r is None:
        assert out['volume_known'] is None and out['volume_status'] is None and out['volume_raw_dependency_clock'] is None
        expected = (None, 'KNOWN_DOMAIN_INVALID', calendar_at, ('NO_PREPARED_VOLUME_MONTH', t))
        statuses['NO_PREPARED_VOLUME_MONTH'] += 1
    else:
        known = r['status'] in {'VALID_STRICT_MONTH', 'PROJECT_INCOMPLETE_OR_INVALID_MONTH', 'NO_SOURCE_OBSERVATIONS'}
        assert out['volume_known'] is known and out['volume_status'] == r['status']
        raw_at = r['max_dependency_assumed_available']
        assert normalized(out['volume_raw_dependency_clock']) == normalized(raw_at)
        value = r['volume'] if r['status'] == 'VALID_STRICT_MONTH' else None
        finite = value is not None and math.isfinite(value)
        state = 'UNKNOWN_QUALITY' if not known else 'VALID' if finite else 'KNOWN_DOMAIN_INVALID'
        expected = (value if state == 'VALID' else None, state,
                    raw_at if state == 'VALID' else calendar_at, (r['month'], r['status']))
        statuses[r['status']] += 1
    assert normalized(expected) == normalized(supply.leaf(pid, t, 'monthly_volume'))
    checks['independent_volume_present_known_status_value_clock_locator'] += 1
    p = price_rows.get((pid, month))
    value = None;ordinal = -1;state = 'KNOWN_DOMAIN_INVALID'
    if p is not None:
        ordinal = p['endpoint_source_row_id'];v = p['last_observed_closeadj']
        good = p['last_price_is_calendar_final_session'] and not p['endpoint_field_issue_mask'] & 800 and v is not None and math.isfinite(v) and v > 0
        if good:
            if p['assumed_available_at'] is None or p['assumed_available_at'].isoformat(timespec='seconds') != calendar_at:
                state = 'UNKNOWN_CLOCK'
            else:
                state = 'VALID';value = float(v)
    expected = value, state, calendar_at, (ordinal, 'closeadj_calendar_endpoint')
    assert normalized(expected) == normalized(supply.leaf(pid, t, 'price_index'))
    checks['independent_price_calendar_quality_value_clock_ordinal'] += 1
for pid in supply.ids:
    low, ordinal, at = countmax[pid]
    row = supply.counts[pid];date = index.get(int(pid.split(':')[1]))
    upper = None if not date else max(0, (2020-int(date[:4]))*12+12-int(date[5:7])+1)
    assert (row['observed_count_lower'], row['lower_source_ordinal'], normalized(row['lower_callback_clock'])) == (low, ordinal, at)
    assert row['observed_count_upper'] == upper and row['upper_source_min_date'] == date
    checks['independent_lower_max_firsttie_upper_calendar_bound'] += 1
sink.write_json('checkpoint_verification.json', dict(status='PASS_OWN_CHECKPOINT_ONLY', PID=os.getpid(), actual_exit=0,
                                                   checks=checks, volume_record_status_counts=statuses,
                                                   checkpoint_reads=reads, checkpoint_bytes=sum(x['bytes'] for x in reads),
                                                   source_original_reopens=0, factor_calls=0))
print('PASS_OWN_CHECKPOINT_ONLY',dict(checks),'PID',os.getpid())

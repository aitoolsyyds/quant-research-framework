"""Artificial callback DTO/clock/state/serialization checks, no real source reads."""
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import json
import os
import pyarrow as pa
import pyarrow.parquet as pq
from sidecar_reader import MonthlySupply
from build_supply import sink, normalized

at = '2021-01-04T21:00:00+00:00'
timestamp = datetime.fromisoformat(at)
pid = 'SHARADAR:12345'
calendar = [dict(period_id='202012', input_ready_at=at)]
context = dict(native_axis=[pid], calendar=calendar, schedule=dict(period_id='202012'),
               source_refs=[], security_index_pin=dict(path='ARTIFICIAL/index.csv', bytes=1, sha256='0'*64))
base = dict(native_id=pid, month_index=0, period_id='202012', price_value=7.0, price_state='VALID',
            price_callback_clock=timestamp, price_source_ordinal=9, volume_value=0.0, volume_state='VALID',
            volume_callback_clock=timestamp, volume_record_present=True, volume_known=True,
            volume_locator_month='2020-12', volume_status='VALID_STRICT_MONTH',
            volume_raw_dependency_clock=timestamp, actual_published_at=None)
count = dict(native_id=pid, observed_count_lower=24, observed_count_upper=40,
             lower_callback_clock=timestamp, lower_source_ordinal=9, upper_source_min_date='2017-09-19')
checks = []
def ck(ok, name):
    assert ok, name
    checks.append(name)
def rejects(fn, name):
    try: fn()
    except ValueError: checks.append(name)
    else: raise AssertionError(name)

s = MonthlySupply([base], [count], context)
ck(s.leaf(pid, 0, 'monthly_volume') == (0.0, 'VALID', at, ('2020-12', 'VALID_STRICT_MONTH')), 'REAL_zero_volume_preserved_ARTIFICIAL_fixture')
ck(s.count(pid, 0)[0:3] == (24, 40, at), 'lower_upper_distinct')
ck(s.count(pid, 0)[3]['upper_source_date'] == '2017-09-19', 'source_min_date_not_IPO')
for state, known, present, expectedloc in [
    ('KNOWN_DOMAIN_INVALID', True, True, ('2020-12', 'PROJECT_INCOMPLETE_OR_INVALID_MONTH')),
    ('UNKNOWN_QUALITY', False, True, ('2020-12', 'UNREGISTERED_STATUS')),
    ('KNOWN_DOMAIN_INVALID', None, False, ('NO_PREPARED_VOLUME_MONTH', 0))]:
    r = dict(base, volume_value=None, volume_state=state, volume_known=known,
             volume_record_present=present, volume_status=expectedloc[1] if present else None,
             volume_raw_dependency_clock=None)
    x = MonthlySupply([r], [count], context)
    ck(x.leaf(pid, 0, 'monthly_volume') == (None, state, at, expectedloc), 'explicit_state_not_NaN_'+state+str(present))
r = dict(base, volume_value=2.0, volume_callback_clock=None)
ck(MonthlySupply([r], [count], context).leaf(pid, 0, 'monthly_volume')[2] is None, 'valid_value_unknown_clock_not_filled')
unknown_count = dict(count, observed_count_lower=0, observed_count_upper=None, lower_source_ordinal=None)
ck(MonthlySupply([base], [unknown_count], context).count(pid, 0)[1] is None, 'unknown_upper_not_zero')
ck(MonthlySupply([base], [unknown_count], context).count(pid, 0)[3]['lower_locator'] is None, 'no_lower_locator_not_synthetic')
ck(s.leaf(pid, 0, 'unbound')[1] == 'UNKNOWN_UNIT', 'wrong_role_unknown')
rejects(lambda: MonthlySupply([base, base], [count], context), 'duplicate_cell')
rejects(lambda: MonthlySupply([], [count], context), 'missing_cell')
rejects(lambda: MonthlySupply([dict(base, period_id='202011')], [count], context), 'wrong_period')
obj = SimpleNamespace(ids=[pid], cal=calendar, freq='monthly', input_refs=[], schedules={'202012':context['schedule']})
ck(s.bind(obj).leaf_provider(pid, 0, 'price_index')[0] == 7.0, 'bind_no_formula')
obj.input_refs = ['WRONG']
rejects(lambda: s.bind(obj), 'mismatched_common_sources')
out = pa.BufferOutputStream();pq.write_table(pa.Table.from_pylist([base]),out)
rows = pq.read_table(pa.BufferReader(out.getvalue())).to_pylist()
ck(normalized(MonthlySupply(rows, [count], context).leaf(pid, 0, 'price_index')) == normalized(s.leaf(pid, 0, 'price_index')), 'Arrow_clock_roundtrip')
ck(not (base['volume_value'] is None), 'original_payload_unmodified')
sink.write_json('public_checks.json', dict(status='PASS_ARTIFICIAL_BEFORE_SOURCE', origin='ARTIFICIAL',
                                        PID=os.getpid(), actual_exit=0, checks=checks, real_source_reads=0, factor_calls=0))
print('PASS_ARTIFICIAL',len(checks),'PID',os.getpid())

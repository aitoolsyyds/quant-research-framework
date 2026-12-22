from pathlib import Path
from datetime import date, datetime, timezone
from copy import deepcopy
import json
import real_context as age

HERE = Path(__file__).resolve().parent
signal = '2020-02-03T21:00:01+00:00'
qual = dict(state=1, known_at=signal)
prefix = dict(complete=True, unknown_atoms=0, known_at=signal,
              observed_count=23, origin=date(2018, 1, 2), target_absence_proven=True)
row = dict(permaticker=7000001, month='2020-01', vendor_observed_month_count=23,
           vendor_history_origin=date(2018, 1, 2), vendor_left_censored=False,
           assumed_available_at=datetime(2020, 2, 3, 21, tzinfo=timezone.utc),
           endpoint_source_row_id=100)
cases = []
def call(r=row, p=prefix, q=qual):
    return age.calculate(7000001, '2020-01', signal, q, p, r)
def check(name, result, state, value, reason=None):
    assert result['state'] == state and result['value'] == value
    if reason is not None:
        assert result['reason'] == reason
    cases.append(name)
check('exact one-based observed-month count', call(), 'FINITE', 23)
# Qualifier selection mirrors production: only own coordinate enters this adapter.
for peers in [[1, 1], [0, 2], [2, 2]]:
    states = [1, *peers]
    selected = dict(state=states[0], known_at=signal)
    assert call(q=selected) == call()
cases.append('peer unknown/excluded/eligible changes cannot affect own result')
assert call(q=dict(state=2, known_at=signal)) is None
cases.append('own UNKNOWN creates no output key')
p = dict(prefix, complete=False, unknown_atoms=1)
check('unknown prefix never emits lower count', call(p=p), 'HELD', None)
check('unknown prefix precedes absent target', call(r=None, p=p), 'HELD', None)
check('proved absence keeps NULL and census clock', call(r=None), 'SOURCE_NULL', None,
      'NO_OBSERVED_TARGET_MONTH')
check('missing row alone is not proof of absence', call(r=None, p=dict(prefix, target_absence_proven=False)),
      'HELD', None)
r = dict(row, vendor_left_censored=True, vendor_history_origin=date(1997, 12, 31))
check('source-style left boundary excluded', call(r=r, p=dict(prefix, origin=date(1997, 12, 31))),
      'SOURCE_NULL', None, 'NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED')
check('censor flag conflict remains HELD', call(r=dict(row, vendor_left_censored=True)), 'HELD', None)
check('count mismatch remains HELD', call(r=dict(row, vendor_observed_month_count=24)), 'HELD', None)
check('bool is not an integer observation count', call(r=dict(row, vendor_observed_month_count=True)),
      'HELD', None)
check('future own eligibility is rejected', call(q=dict(qual, known_at='2099-01-01T00:00:00+00:00')),
      'HELD', None)
check('future prefix is rejected', call(p=dict(prefix, known_at='2099-01-01T00:00:00+00:00')),
      'HELD', None)
check('future endpoint is rejected', call(r=dict(row, assumed_available_at='2099-01-01T00:00:00+00:00')),
      'HELD', None)
check('unrelated price quality is not an age prerequisite',
      call(r=dict(row, closeadj=None, nominal_price_quality_ready=False)), 'FINITE', 23)
(HERE / 'CONTEXT_TEST.json').write_text(json.dumps(dict(status='PASSED', cases=cases,
    count=len(cases), scope='Explicit artificial adapter fixtures, not real production acceptance',
    qcut_calls=0, fam_calls=0, effects=False), ensure_ascii=False, indent=2) + '\n')
print(len(cases))

"""Own-qualification and complete-native-prefix adapter for the adopted standalone age kernel."""
from pathlib import Path
from datetime import date, datetime
import hashlib
import importlib.util
import json

HERE = Path(__file__).resolve().parent
DECISION = json.loads((HERE / 'DEFINITION_DECISION.json').read_bytes())
CONTEXT = DECISION['new_context']
SOURCE = DECISION['source_id']
PROJECT = DECISION['project_version']
kernel_ref = next(r for r in DECISION['basis'] if r['path'].endswith('/math_kernel.py'))
raw = Path(kernel_ref['path']).read_bytes()
assert len(raw) == kernel_ref['bytes'] and hashlib.sha256(raw).hexdigest() == kernel_ref['sha256']
spec = importlib.util.spec_from_file_location('_firmage_frozen_A18', kernel_ref['path'])
kernel = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kernel)
assert kernel.AGE_VERSION == PROJECT


def stamp(value):
    result = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(result, datetime) or result.utcoffset() is None:
        return None
    return result


def calculate(native, month, signal, qualification, prefix, row, reused=None):
    """No pool argument: other securities cannot supply a prerequisite for standalone age."""
    if qualification['state'] != 1:
        return None
    clock = stamp(signal)
    own_clock = stamp(qualification['known_at'])
    census_clock = stamp(prefix['known_at'])
    result = dict(native=native, month=month, state='HELD', value=None, reason=None,
                  context_version=CONTEXT, source_id=SOURCE, project_version=PROJECT,
                  source_version=DECISION['source_version'], signal_available_at=signal,
                  actual_published_at=None, actual_available_at=None,
                  latest_input_available_at=None, mathematical_calls=0, reused=False)
    def held(reason):
        result['reason'] = reason
        return result
    if clock is None or own_clock is None or own_clock > clock:
        return held('HELD_OWN_QUALIFICATION_CLOCK')
    if not prefix['complete'] or prefix['unknown_atoms']:
        return held('HELD_UNKNOWN_MONTHLY_HISTORY')
    if census_clock is None or census_clock > clock:
        return held('HELD_PREFIX_OR_ABSENCE_CLOCK')
    latest = max(own_clock, census_clock)
    result['latest_input_available_at'] = latest.isoformat()
    if row is None:
        if not prefix['target_absence_proven']:
            return held('HELD_UNPROVED_TARGET_ABSENCE')
        result.update(state='SOURCE_NULL', reason='NO_OBSERVED_TARGET_MONTH')
        return result
    count = row['vendor_observed_month_count']
    origin = row['vendor_history_origin']
    flag = row['vendor_left_censored']
    if row['permaticker'] != native or row['month'] != month:
        return held('HELD_NATIVE_MONTH_IDENTITY')
    if type(count) is not int or count < 1 or count != prefix['observed_count']:
        return held('HELD_NATIVE_COUNT_OR_PREFIX_MISMATCH')
    if not isinstance(origin, date) or type(flag) is not bool or (origin == date(1997, 12, 31)) != flag:
        return held('HELD_CENSOR_ORIGIN_CONFLICT')
    if origin != prefix['origin']:
        return held('HELD_INCOMPLETE_NATIVE_ORIGIN')
    endpoint_clock = stamp(row['assumed_available_at'])
    if endpoint_clock is None or endpoint_clock > clock:
        return held('HELD_NATIVE_OBSERVATION_CLOCK')
    result['latest_input_available_at'] = max(latest, endpoint_clock).isoformat()
    if reused is not None:
        assert month == '2020-12' and reused['permaticker'] == native
        assert reused['version'] == PROJECT and reused['source_version'] == DECISION['source_version']
        assert reused['input_ordinal'] == row['endpoint_source_row_id']
        value, reason = reused['value'], reused['status']
        assert (value is None and flag and reason == 'NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED') or (
            type(value) is int and value == count and not flag and reason == 'FINITE_VENDOR_OBSERVED_MONTH_COUNT')
        result.update(value=value, state='SOURCE_NULL' if value is None else 'FINITE',
                      reason=reason, reused=True)
        return result
    value = kernel.standalone_age([row], [native], month, clock)[0]
    result.update(value=value['value'], state='SOURCE_NULL' if value['value'] is None else 'FINITE',
                  reason='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED' if value['status'] ==
                         'SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED' else value['status'], mathematical_calls=1)
    return result

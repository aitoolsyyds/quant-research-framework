"""Pinned independent AST math with field-specific state, clock and dependency tracking.

No production operators/kernels are imported. Correlation's shadow visits both
argument windows, matching the frozen producer's eager argument evaluation.
"""
from datetime import datetime
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from math import isfinite
from pathlib import Path
from types import ModuleType, SimpleNamespace
import json
import sys

HERE = Path(__file__).resolve().parent
MASKS = {'open':897, 'high':898, 'low':900, 'close':776, 'volume':784}
FIELDS = tuple(MASKS)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def aware(value):
    result = datetime.fromisoformat(value) if isinstance(value, str) else value
    require(isinstance(result, datetime) and result.utcoffset() is not None, 'AWARE_CLOCK_REQUIRED')
    return result


def frozen_module(ref, name):
    path = Path(ref['path'])
    raw = path.read_bytes()
    require(path.resolve() == path and len(raw) == ref['bytes'] and sha256(raw).hexdigest() == ref['sha256'], 'ORACLE_CODE_PIN')
    module = ModuleType(name)
    module.__file__ = str(path)
    exec(compile(raw, str(path), 'exec'), vars(module))
    return module


class Leaves:
    def __init__(self, native, calendar, physical_rows, covered, signal_at, input_manifest_sha256):
        self.native = native
        self.calendar = calendar
        self.rows = physical_rows
        self.covered = covered
        self.signal = aware(signal_at)
        self.input_manifest_sha256 = input_manifest_sha256
        self.refs = {}
        self.held = set()
        self.nulls = set()
        self.max_clock = None

    def fail_held(self, reason, position, field):
        self.held.add(f'{reason}:SHARADAR:{self.native}:{position}:{field}')
        return None

    def get(self, position, field):
        if field == 'returns':
            # Original Eight.get returns None before accessing a t=0 return.
            if position < 1 or position >= len(self.calendar):
                return None
            current = self.get(position, 'close')
            previous = self.get(position - 1, 'close')
            return None if current is None or previous is None else (current - previous) / previous
        require(field in MASKS, 'UNREGISTERED_INDEPENDENT_LEAF_FIELD')
        if not 0 <= position < len(self.calendar):
            self.nulls.add('STRUCTURAL_PREHISTORY')
            return None
        appointment = self.calendar[position]
        day = appointment['date']
        expected = aware(appointment['ready_at'])
        row = self.rows.get(day)
        locator = None
        if row is None:
            locator = ['NO_OBSERVATION_IN_ACCEPTED_CENSUS', self.native, day, field, self.input_manifest_sha256]
            self.refs[(position, field)] = dict(observation=day, field=field, locator=locator)
            if not self.covered:
                return self.fail_held('UNPROVED_INPUT_OR_COVERAGE', position, field)
            known = expected
            state = 'SOURCE_NULL'
            value = None
        else:
            require(row['date'] == day and row['native_security_id'] == self.native and
                    row['source_namespace_id'] == (2 if self.native in {641563,641950} else 1) and row['published_at'] is None and
                    row['available_at'] is None, 'ROW_ROLE_OR_ACTUAL_CLOCK')
            locator = row['source_row_id']
            require(type(locator) is int and locator >= 0, 'SOURCE_ORDINAL')
            self.refs[(position, field)] = dict(observation=day, field=field, locator=locator)
            bits = row['field_issue_mask']
            purpose = row[field + '_purpose_quality_ready']
            require(type(bits) is int and type(purpose) is bool and
                    purpose == ((bits & MASKS[field]) == 0), 'FIELD_PURPOSE_MASK_DRIFT')
            value = row[field]
            if isinstance(value, dict) and set(value) == {'nonfinite_float'}:
                value = float(value['nonfinite_float'])
            domain = row[field + '_domain_ready']
            require(domain is None if value is None else domain ==
                    (isfinite(value) and (value >= 0 if field == 'volume' else value > 0)), 'FIELD_DOMAIN_FLAG_DRIFT')
            known_raw = row['assumed_available_at']
            known = None if known_raw is None else aware(known_raw)
            # D67 quote_leaf classifies against each leaf's own modeled ready_at,
            # then cell_asof checks that same own-node cutoff before RealContext.
            if known is None:
                return self.fail_held('UNKNOWN_ASSUMED_CLOCK', position, field)
            if known > expected:
                return self.fail_held('INPUT_AFTER_OWN_ASOF', position, field)
            if known != expected:
                return self.fail_held('NEXT_SESSION_ASSUMPTION_UNPROVED', position, field)
            if bits & MASKS[field]:
                return self.fail_held('G2_PURPOSE_QUALITY', position, field)
            if value is None:
                state = 'SOURCE_NULL'
            elif type(value) not in (int, float) or not isfinite(value) or (value < 0 if field == 'volume' else value <= 0):
                return self.fail_held('PRICE_ROLE_DOMAIN', position, field)
            else:
                state = 'VALID'
        if known < expected or known > self.signal:
            return self.fail_held('INPUT_CLOCK_NOT_READY', position, field)
        self.max_clock = max(known, self.max_clock) if self.max_clock is not None else known
        if state != 'VALID':
            self.nulls.add(state)
            return None
        return Fraction.from_float(float(value))


def make_oracle(module, leaves, native):
    class Traced(module.SourceASTOracle):
        def get(self, security, position, field):
            require(security == native, 'SINGLE_SECURITY_ORACLE_ONLY')
            return leaves.get(position, field)

        def ev(self, node, security, position):
            if node['kind'] == 'input' and position < 0:
                # The source AST's t<0 shortcut has no leaf call; record the
                # producer's structural-null semantics without inventing a ref.
                return leaves.get(position, node['name'])
            if node['kind'] == 'call' and node['name'] in ('correlation', 'covariance') and position >= 0:
                arguments = node['args']
                width = int(Fraction(arguments[-1]['literal']))
                # Numeric math stays in the original independent interpreter.
                # Visit both operands before its NULL shortcut so a held second
                # operand is retained even if the first contains SOURCE_NULL.
                for argument in arguments[:2]:
                    for point in range(position - width + 1, position + 1):
                        self.ev(argument, security, point)
            return super().ev(node, security, position)

        def rank(self, *unused):
            raise ValueError('CROSS_SECTIONAL_RANK_FORBIDDEN_FOR_DAILY6')

    pools = [[native] for _ in leaves.calendar]
    if 'matrices' in module.SourceASTOracle.__init__.__code__.co_varnames:
        return Traced({'close':SimpleNamespace(shape=(1, len(pools)))}, [native], pools)
    return Traced({}, pools, {})


def evaluate(spec, module, sample, native_input, calendar):
    day, native, source, component = sample['key']
    require(source == spec['source_id'] and component == 'raw' and
            native_input['native'] == native and type(native_input['covered']) is bool, 'SAMPLE_SCOPE')
    dates = [row['date'] for row in calendar]
    require(dates == sorted(set(dates)) and day in dates, 'SAMPLE_CALENDAR_SCOPE')
    endpoint = dates.index(day)
    require(endpoint >= sample['window_sessions'] - 1, 'COMPLETE_CALENDAR_PREWARM_REQUIRED')
    require(aware(sample['qualification_model_at']) <= aware(sample['signal_available_at']), 'QUALIFICATION_CLOCK')
    leaves = Leaves(native, calendar, native_input['rows'], native_input['covered'], sample['signal_available_at'], native_input['input_manifest_sha256'])
    oracle = make_oracle(module, leaves, native)
    result = oracle.compute([spec], endpoint)[source.split(':')[-1]][native]
    state = 'HELD' if leaves.held else 'SOURCE_NULL' if result is None else 'FINITE'
    if state == 'FINITE':
        require(isinstance(result, (Fraction, Decimal)) and isfinite(float(result)), 'FINITE_INDEPENDENT_VALUE')
    row = dict(key=sample['key'], state=state, dependencies=[leaves.refs[k] for k in sorted(leaves.refs)],
        held_reasons=sorted(leaves.held), known_null_reasons=sorted(leaves.nulls),
        latest_input_available_at=None if leaves.max_clock is None else leaves.max_clock.isoformat(),
        qualification_model_at=sample['qualification_model_at'], signal_available_at=sample['signal_available_at'],
        actual_available_at=None, actual_published_at=None, origin=native_input['origin'],
        all_keys_independent_arithmetic=False)
    if state == 'FINITE':
        if isinstance(result, Fraction):
            row['exact'] = str(result)
        else:
            row['raw'] = float(result)
            row['decimal_diagnostic'] = str(result)
    else:
        row['raw'] = None
    row['known_undefined_reason'] = ('SOURCE_OR_DOMAIN_UNDEFINED' if leaves.nulls else 'PROJECT_MATH_UNDEFINED') if state == 'SOURCE_NULL' else None
    return row

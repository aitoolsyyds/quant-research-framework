"""Versioned artificial supply for accepted History2 and native tail beta."""
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from fractions import Fraction
from functools import cache
from importlib import util
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
VERSION = 'A64_HISTORY_BETA_ARTIFICIAL_SUPPLY_V1'
MEAN = 'OSAP:2026.10:MeanRankRevGrowth'
RD = 'OSAP:2026.10:RDAbility'
BETA = 'OSAP:2026.10:BetaTailRisk'


@cache
def load(relative, name):
    spec = util.spec_from_file_location(name, ROOT / relative)
    module = util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def history_module():
    return load('D_历史截面均秩与RD两项共享上下文_v38/component.py', '_a64_history_d38')


def beta_module():
    return load('D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py', '_a64_beta_native')


def aware(text):
    stamp = datetime.fromisoformat(text)
    if stamp.utcoffset() is None:
        raise ValueError('AWARE_CLOCK_REQUIRED')
    return stamp


def native_keys(values):
    keys = set(values)
    if len(keys) != len(values) or any(not re.fullmatch(r'ARTIFICIAL:[1-9][0-9]*', x) for x in keys):
        raise ValueError('UNIQUE_ARTIFICIAL_NATIVE_IDS_REQUIRED')
    return keys


def month_code(text):
    if not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])', text):
        raise ValueError('HYPHENATED_MONTH_REQUIRED')
    return text.replace('-', '')


def at_or_none(text):
    return aware(text) if text is not None else None


def latest(clocks):
    return max((t for t in clocks if t is not None), key=aware, default=None)


def known_before(notice, asof):
    return aware(notice['known_at']) <= aware(asof)


def affected_notice(cells, notices, asof):
    """Share D24's filing-bound check; only passed-in consumed cells are eligible."""
    hist = history_module()
    eligible = [n for n in notices if known_before(n, asof)
                and any(c['filing_date'] < n['filing_date'] for c in cells)]
    if not eligible:
        return None, None
    clocks = {n['filing_date']: n['known_at'] for n in eligible}
    return hist.k.carried_notice_reason(cells, eligible, asof, clocks.get), latest(clocks.values())


def make_history(hist, supply):
    class History(hist.Context):
        def __init__(self):
            snapshots = [dict(node, histories=supply['annual_histories'])
                         for node in supply['history_nodes']]
            super().__init__(dict(origin='ARTIFICIAL', synthetic=True, version=hist.VERSION,
                                  snapshots=snapshots, schedules=[]))
            self.notices = deepcopy(supply['annual_notices'])
            self.rank_memo = {}
            for sid, notices in self.notices.items():
                native_keys([sid])
                seen = set()
                for notice in notices:
                    filed = date.fromisoformat(notice['filing_date'])
                    if (filed in seen or filed > aware(notice['known_at']).date()
                            or notice['actual_published_at'] is not None
                            or notice['field_scope'] != 'UNKNOWN'
                            or not notice['locator'].startswith('ARTIFICIAL:')):
                        raise ValueError('INVALID_ARTIFICIAL_NOTICE')
                    seen.add(filed)
            for entry in supply['annual_histories'].values():
                if any(f.get('actual_published_at') is not None or f.get('actual_available_at') is not None
                       for f in entry['facts']):
                    raise ValueError('ACTUAL_FINANCIAL_CLOCK_NOT_SUPPLIED')

        def history(self, m, sid):
            key = (m, sid)
            if key in self.memo:
                return self.memo[key]
            rows, error, refs = super().history(m, sid)
            if error:
                return rows, error, refs
            snapshot = self.snapshot(m)
            asof = snapshot['asof_at']
            rows = [r for r in rows if hist.k.month(r['reportperiod']) + 6 <= m]
            locators = {c['source_ref']['parquet_physical_ordinal']: c
                        for r in rows for c in r['cells'].values()}
            refs = [r for r in refs if r['locator'] in locators]
            h = snapshot['histories'][sid]
            unresolved = {f['reportperiod'] for f in h['facts']
                          if f['assumed_available_at'] is None and aware(f['known_at']) <= aware(asof)}
            for row in rows:
                if row['reportperiod'] in unresolved:
                    row['_context_reason'] = 'HELD_SOURCE_TIMING_UNRESOLVED'
            active = [n for n in self.notices.get(sid, []) if known_before(n, asof)]
            for ref in refs:
                cell = locators[ref['locator']]
                # A later eligible corrected vintage can retire the earlier filing dependency.
                reason, stamp = affected_notice([cell], active, asof)
                if reason:
                    cell['status'] = 'dependent_nonreliance_scope_review'
                    ref['status'] = cell['status']
                    ref['known_at'] = latest([ref['known_at'], stamp])
                    ref['notice_locators'] = [n['locator'] for n in active if n['filing_date'] > cell['filing_date']]
            self.memo[key] = rows, None, refs
            return self.memo[key]

        def ranks(self, m):
            if m not in self.rank_memo:
                node = self.snapshot(m)
                lag = self.snapshot(m - 12)
                # The denominator's selected vintage must be possible at this
                # ranking node, even when the final scoring decision is later.
                if (node is not None and lag is not None
                        and aware(lag['asof_at']) > aware(node['asof_at'])):
                    _, pool_error, clocks = self.pool(m)
                    reason = pool_error or 'HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF'
                    self.rank_memo[m] = {}, reason, [], clocks
                    return self.rank_memo[m]
                with localcontext() as context:
                    context.prec = 80
                    context.rounding = ROUND_HALF_EVEN
                    self.rank_memo[m] = super().ranks(m)
            return self.rank_memo[m]

    return History()


class Prepared:
    def __init__(self, supplied):
        if supplied['origin'] != 'ARTIFICIAL' or supplied['version'] != VERSION:
            raise ValueError('ARTIFICIAL_SUPPLY_VERSION_REQUIRED')
        supply = deepcopy(supplied)
        self.h = history_module()
        self.b = beta_module()
        self.history = make_history(self.h, supply)
        self.target_pools = {}
        for node in supply['output_pools']:
            period = node['period_id']
            self.h.month(period)
            if period in self.target_pools:
                raise ValueError('DUPLICATE_OUTPUT_POOL')
            self.target_pools[period] = (native_keys(node['members']), aware(node['known_at']),
                                         node['complete'] is True)
        self.beta_histories = {}
        native_keys(list(supply['beta_targets']))
        for sid, rows in supply['beta_targets'].items():
            ordered = {}
            for r in rows:
                month = month_code(r['month'])
                if month in ordered:
                    raise ValueError('DUPLICATE_TARGET_OBSERVED_MONTH')
                if r['assumed_available_at'] is not None:
                    r['assumed_available_at'] = aware(r['assumed_available_at'])
                if r['actual_available_at'] is not None or r['actual_published_at'] is not None:
                    raise ValueError('ACTUAL_TARGET_CLOCK_NOT_SUPPLIED')
                ordered[month] = r
            self.beta_histories[sid] = sorted(ordered.items())
        self.namespace = native_keys(supply['beta_reference_native_ids'])
        if not self.namespace or not set(self.beta_histories) <= self.namespace:
            raise ValueError('COMPLETE_REFERENCE_NAMESPACE_REQUIRED')
        self.reference = {}
        for ref in supply['beta_reference_months']:
            month = ref['month']
            month_code(month)
            if month in self.reference:
                raise ValueError('DUPLICATE_REFERENCE_MONTH')
            self.reference[month] = ref
        # The calendar is a distinct source from price rows; clocks come from the first following session.
        self.ref_clocks = self.b.month_clocks(supply['calendar'], self.reference,
                                             datetime.max.replace(tzinfo=timezone.utc))
        self.tail_cache = {}

    def tail(self, month):
        if month in self.tail_cache:
            return self.tail_cache[month]
        ref = self.reference.get(month)
        if ref is None:
            return dict(status='HELD_MISSING_REFERENCE_MONTH', value=None)
        expected = {tuple(key) for key in ref['census']}
        rows = ref['rows']
        actual = {(r['session_date'], r['security_id']) for r in rows}
        if (not ref['complete'] is True or set(ref['native_ids']) != self.namespace
                or len(ref['native_ids']) != len(self.namespace)
                or expected != actual or len(actual) != len(rows) or len(expected) != len(ref['census'])
                or any(not day.startswith(month + '-') or sid not in self.namespace
                       for day, sid in expected)):
            result = dict(status='HELD_INCOMPLETE_REFERENCE_POOL', value=None,
                          expected_rows=len(expected), actual_rows=len(rows))
        else:
            normalized = []
            for r in rows:
                date.fromisoformat(r['session_date'])
                if r['actual_available_at'] is not None or r['actual_published_at'] is not None:
                    raise ValueError('ACTUAL_REFERENCE_CLOCK_NOT_SUPPLIED')
                normalized.append(dict(r, assumed_available_at=at_or_none(r['assumed_available_at'])))
            result = self.b.tail_stream(normalized, self.ref_clocks[month], accepted_v16_rules=True)
            result['input_locators'] = [f"ARTIFICIAL:beta-ref:{r['v16_bucket']}:{r['v16_file_ordinal']}"
                                        for r in normalized]
        self.tail_cache[month] = result
        return result

    def calculate(self, schedules, source_ids=(MEAN, RD, BETA)):
        if len(source_ids) != len(set(source_ids)) or set(source_ids) - {MEAN, RD, BETA}:
            raise ValueError('REQUESTED_SOURCE_SCOPE')
        rows = []
        seen = set()
        for schedule in schedules:
            period, signal = schedule['period_id'], schedule['signal_available_at']
            m = self.h.month(period)
            at = aware(signal)
            if at.date() <= date.fromisoformat(self.h.k.date_end(m)):
                raise ValueError('SIGNAL_NOT_AFTER_PERIOD_END')
            ids = schedule['output_members']
            native_keys(ids)
            qualification = self.target_pools.get(period)
            if qualification is not None and not set(ids) <= qualification[0]:
                raise ValueError('OUTPUT_OUTSIDE_DECLARED_TARGET_POOL')
            for sid in ids:
                key = (period, sid)
                if key in seen:
                    raise ValueError('DUPLICATE_REQUEST_KEY')
                seen.add(key)
            reason = None
            if qualification is None or not qualification[2]:
                reason = 'HELD_INCOMPLETE_OUTPUT_QUALIFICATION'
            elif qualification[1] > at:
                reason = 'HELD_FUTURE_OUTPUT_QUALIFICATION'
            for source in source_ids:
                if reason:
                    for sid in ids:
                        raw = self._base(source, period, signal, sid)
                        raw.update(value_status='HELD', reason=reason,
                                   latest_input_available_at=qualification[1].isoformat() if qualification else None)
                        rows.append(raw)
                elif source == BETA:
                    rows.extend(self._betas(period, signal, ids, qualification[1].isoformat()))
                else:
                    rows.extend(self._historical(source, schedule, qualification[1].isoformat()))
        return rows

    def _base(self, source, period, signal, sid):
        if source == BETA:
            project, unit, kind = self.b.VERSION, 'PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE', 'float64'
        else:
            project, unit = self.h.SPECS[source]
            kind = 'decimal80_text'
        return dict(origin='ARTIFICIAL', test_only=True, context_version=VERSION, source_id=source,
                    source_version=self.h.SOURCE, project_version=project, unit_basis=unit,
                    value_kind=kind, period_id=period, security_id=sid, signal_available_at=signal,
                    actual_published_at=None, actual_available_at=None, raw_value=None,
                    raw_exact_rational_diagnostic=None, input_locators=[], latest_input_available_at=None)

    def _historical(self, source, schedule, qualification_at):
        period, signal, ids = (schedule[k] for k in ('period_id', 'signal_available_at', 'output_members'))
        m = self.h.month(period)
        pool, pool_reason, times = self.history.pool(m)
        if pool_reason or not set(ids) <= set(pool):
            return [dict(self._base(source, period, signal, sid), value_status='HELD',
                         reason=pool_reason or 'HELD_OUTPUT_REFERENCE_MEMBERSHIP_UNRESOLVED',
                         latest_input_available_at=latest(times + [qualification_at])) for sid in ids]
        rank_nodes = [m - 12*i for i in range(1, 6)] if source == MEAN else []
        parts = [self.history.ranks(node) for node in rank_nodes]
        result = []
        for sid in ids:
            (carrier, carrier_state), refs = self.history.carrier(m, sid)
            refs = list(refs)
            clocks = list(times) + [qualification_at]
            status, reason, value, exact, detail = 'HELD', None, None, None, {}
            notice_locators = []
            if source == MEAN:
                for _, error, consumed, stamps in parts:
                    reason = reason or error
                    refs.extend(consumed)
                    clocks.extend(stamps)
                rank_map = [part[0] for part in parts]
                if reason is None:
                    rational, status, reason = self.h.k.weighted_rank(rank_map, sid, carrier_state)
                    if rational is not None:
                        exact = rational
                        with localcontext() as context:
                            context.prec = 80
                            context.rounding = ROUND_HALF_EVEN
                            value = Decimal(rational.numerator) / Decimal(rational.denominator)
                detail = dict(rank_nodes=[self.h.k.period(node) for node in rank_nodes],
                              ranks=[part.get(sid, {}).get('rank') for part in rank_map])
            elif carrier_state != 'VALID_CARRIER':
                reason = carrier_state
                status = 'SOURCE_NULL' if reason.startswith('SOURCE_NULL') else 'HELD'
            else:
                cohort = self.h.k.month(carrier['reportperiod']) + 6
                part, reason, consumed, stamps = self.history.rdcohort(cohort)
                refs.extend(consumed)
                clocks.extend(stamps)
                case = part.get(sid)
                detail = dict(annual_cohort=self.h.k.period(cohort),
                              annual_reportperiod=carrier['reportperiod'],
                              rd_intensity_tercile=case.get('bin') if case else None)
                if reason is None and case is None:
                    status, reason = 'SOURCE_NULL', 'ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT'
                elif reason is None and case['reportperiod'] != carrier['reportperiod']:
                    reason = 'COHORT_REPORT_CARRIER_MISMATCH'
                elif reason is None:
                    reason = case['reason']
                    if case['value'] is None:
                        status = 'HELD' if case['state'].startswith('HELD') else 'SOURCE_NULL'
                    else:
                        cells = case['current_input_cells'] + [c for item in case['annual_inputs'] for c in item['input_cells']]
                        notes = self.history.notices.get(sid, [])
                        reason, notice_clock = affected_notice(cells, notes, signal)
                        if reason:
                            clocks.append(notice_clock)
                            notice_locators.extend(n['locator'] for n in notes if known_before(n, signal)
                                                   and any(c['filing_date'] < n['filing_date'] for c in cells))
                        else:
                            status, value = 'FINITE', Decimal(case['value'])
            for ref in refs:
                clocks.extend([ref['clock'], ref['known_at']])
                notice_locators.extend(ref.get('notice_locators', []))
            clock = latest(clocks)
            if clock is not None and aware(clock) > aware(signal):
                status, reason, value, exact = 'HELD', 'FUTURE_REQUIRED_CONTEXT_CLOCK', None, None
            raw = self._base(source, period, signal, sid)
            raw.update(value_status=status, reason=reason, raw_value=value, latest_input_available_at=clock,
                       input_locators=sorted({ref['locator'] for ref in refs} | set(notice_locators)),
                       raw_exact_rational_diagnostic=exact, diagnostic=detail)
            result.append(raw)
        return result

    def _betas(self, period, signal, ids, qualification_at):
        for sid in ids:
            z = self._base(BETA, period, signal, sid)
            window = [row for m, row in self.beta_histories.get(sid, []) if m <= period][-120:]
            if sid not in self.beta_histories:
                z.update(value_status='HELD', reason='HELD_UNKNOWN_TARGET_HISTORY_SUPPLY',
                         latest_input_available_at=qualification_at)
            elif not window or month_code(window[-1]['month']) != period:
                z.update(value_status='SOURCE_NULL', reason='NO_OBSERVED_TARGET_MONTH',
                         latest_input_available_at=qualification_at)
            else:
                months = [row['month'] for row in window]
                future = [self.ref_clocks[m].isoformat() for m in months
                          if m in self.ref_clocks and self.ref_clocks[m] > aware(signal)]
                if future:
                    z.update(value_status='HELD', reason='FUTURE_REQUIRED_CONTEXT_CLOCK',
                             latest_input_available_at=latest(future))
                else:
                    tails = {month: self.tail(month) for month in months}
                    ans = self.b.beta_window(window, tails, self.ref_clocks, accepted_v16_rules=True)
                    state = ans['status']
                    value = ans['value']
                    z.update(value_status='FINITE' if value is not None else
                                      'SOURCE_NULL' if state == 'NATIVE_LT72_VALID_PAIRS' else 'HELD',
                             reason=None if value is not None else state, raw_value=value,
                             raw_exact_rational_diagnostic=Fraction(ans['exact_beta']) if value is not None else None,
                             latest_input_available_at=latest([ans['latest_required_assumed_at'], qualification_at]),
                             input_locators=[f"ARTIFICIAL:beta-target:{r['v16_bucket']}:{r['v16_file_ordinal']}" for r in window],
                             diagnostic=dict(observed_rows=ans['window_observed_rows'], pairs=ans['pairs'],
                                             intercept=ans.get('intercept'), window_details=ans['window_details'],
                                             reference_census=[dict(month=m, status=tails[m]['status'],
                                                 population_rows=tails[m].get('population_rows'),
                                                 valid_rows=tails[m].get('valid_rows'),
                                                 reason_counts=tails[m].get('reason_counts'),
                                                 threshold=tails[m].get('cutoff'),
                                                 tail_rows=tails[m].get('n'),
                                                 input_locators=tails[m].get('input_locators', []),
                                                 reference_clock=self.ref_clocks[m].isoformat() if m in self.ref_clocks else None)
                                                 for m in months]))
            yield z

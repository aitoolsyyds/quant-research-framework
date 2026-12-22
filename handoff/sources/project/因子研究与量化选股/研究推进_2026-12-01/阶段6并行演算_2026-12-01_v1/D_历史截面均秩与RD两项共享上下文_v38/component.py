"""Supplied synthetic annual cohorts; delegates all factor arithmetic to adopted D24/D23."""
from pathlib import Path
from datetime import datetime, date, timezone
from decimal import Decimal, localcontext, ROUND_HALF_EVEN
from copy import deepcopy
import importlib.util
import re

HERE = Path(__file__).resolve().parent
PURE = HERE.parent / 'D_收入研发真实计算runner_v24/predictors.py'
spec = importlib.util.spec_from_file_location('_D38_PINNED_PURE_D24', PURE)
k = importlib.util.module_from_spec(spec)
spec.loader.exec_module(k)
VERSION = 'S08_SUPPLIED_ARTIFICIAL_HISTORICAL_COHORT_1'
SOURCE = '9f053398c4995651d822e90d81526d0644c6f3e5'
SPECS = {
 'OSAP:2026.10:MeanRankRevGrowth': ('SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21', 'weightedordinalrank'),
 'OSAP:2026.10:RDAbility': ('SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21', 'log-sales-growth perlogRDintensity slope')}
FIELDS = {'revenue': 'NATIVE_REVENUE', 'revenueusd': 'VENDOR_USD_REVENUE', 'rnd': 'NATIVE_RD_EXPENSE'}


def clock(s):
    v = datetime.fromisoformat(s)
    if v.tzinfo is None or v.utcoffset() is None:
        raise ValueError('AWARE_CLOCK_REQUIRED')
    return v.astimezone(timezone.utc)


def month(s):
    if type(s) is not str or not re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])', s):
        raise ValueError('YYYYMM_REQUIRED')
    date(int(s[:4]), int(s[4:]), 1)
    return int(s[:4])*12 + int(s[4:])-1


def request(source_id):
    project, unit = SPECS[source_id]
    return dict(source_id=source_id, source_version=SOURCE, project_version=project,
                context_version=VERSION, unit=unit, method='D.RD.Decimal80.CenteredOLS.QRcheck.23')


class Context:
    def __init__(self, dto):
        if dto.get('origin') != 'ARTIFICIAL' or dto.get('version') != VERSION:
            raise ValueError('EXPLICIT_SYNTHETIC_CONTEXT_REQUIRED')
        if dto.get('synthetic') is not True:
            raise ValueError('SYNTHETIC_DECLARATION_REQUIRED')
        self.dto = deepcopy(dto)
        dto = self.dto
        self.snapshots = {}
        self.memo = {}
        self.rd_memo = {}
        for s in dto['snapshots']:
            p = s['period_id']
            m = month(p)
            if m in self.snapshots:
                raise ValueError('DUPLICATE_SNAPSHOT_MONTH')
            if clock(s['model_at']).date() <= date.fromisoformat(k.date_end(m)):
                raise ValueError('MODEL_NOT_AFTER_PERIOD_END')
            if clock(s['model_at']) > clock(s['asof_at']):
                raise ValueError('MODEL_AFTER_ASOF')
            if len(s['pool']['members']) != len(set(s['pool']['members'])):
                raise ValueError('DUPLICATE_REFERENCE_MEMBER')
            for sid in set(s['pool']['members']) | set(s['histories']):
                if not re.fullmatch(r'ARTIFICIAL:[1-9][0-9]*', sid):
                    raise ValueError('SYNTHETIC_NUMERIC_ID_REQUIRED')
            self.snapshots[m] = s

    def snapshot(self, m):
        return self.snapshots.get(m)

    def pool(self, m):
        s = self.snapshot(m)
        if s is None:
            return [], 'HELD_MISSING_COHORT', []
        p = s['pool']
        clocks = [s['model_at'], s['asof_at'], p['known_at']]
        if p.get('complete') is not True:
            return p['members'], 'HELD_INCOMPLETE_REFERENCE_POOL', clocks
        if clock(p['known_at']) > clock(s['asof_at']):
            return p['members'], 'HELD_FUTURE_POOL_CLOCK', clocks
        return p['members'], None, clocks

    def history(self, m, sid):
        """Version select only supplied synthetic candidates, never read a financial reader."""
        key = (m, sid)
        if key in self.memo:
            return self.memo[key]
        s = self.snapshot(m)
        if s is None:
            return [], 'HELD_MISSING_COHORT', []
        h = s['histories'].get(sid)
        if h is None or h.get('complete') is not True:
            return [], 'HELD_UNKNOWN_HISTORY', []
        if not isinstance(h.get('entity_id'), str) or not h['entity_id'].startswith('ARTIFICIAL_ENTITY:'):
            return [], 'HELD_UNKNOWN_ENTITY', []
        groups = {}
        for row in h['facts']:
            if row['security_id'] != sid or row['entity_id'] != h['entity_id']:
                return [], 'HELD_CROSS_ENTITY', []
            if type(row['revision']) is not int or row['revision'] < 0:
                return [], 'HELD_INVALID_REVISION', []
            try:
                date.fromisoformat(row['reportperiod'])
                date.fromisoformat(row['filing_day'])
                if not re.fullmatch(r'[0-9]{4}-FY', row['fiscalperiod']):
                    return [], 'HELD_INVALID_FISCAL_LABEL', []
            except (ValueError, TypeError):
                return [], 'HELD_INVALID_REPORT_KEY', []
            # Future revisions do not erase earlier legitimate observations.
            if clock(row['known_at']) > clock(s['asof_at']):
                continue
            at = row['assumed_available_at']
            if at is not None and clock(at) > clock(s['asof_at']):
                continue
            groups.setdefault(row['reportperiod'], []).append(row)
        rows, used = [], []
        for report, versions in sorted(groups.items()):
            rev = max(v['revision'] for v in versions)
            latest = [v for v in versions if v['revision'] == rev]
            original = latest[0]
            chronology = sorted(versions, key=lambda x: x['revision'])
            bad_order = any(a['revision'] < b['revision'] and a['filing_day'] > b['filing_day']
                            for a, b in zip(chronology, chronology[1:]))
            row = dict(security_id=sid, reportperiod=report,
                       fiscalperiod=original['fiscalperiod'], dimension=original['dimension'], cells={})
            row['_context_reason'] = None
            row['_selected_locator'] = original['locator']
            if bad_order:
                row['_context_reason'] = 'HELD_REVISION_FILING_ORDER_CONFLICT'
            if len(latest) != 1:
                row['_context_reason'] = 'HELD_LATEST_VINTAGE_CONFLICT'
            if original['dimension'] != 'ARY':
                row['_context_reason'] = 'HELD_ANNUAL_ONLY_NOT_ARQ_OR_ART'
            for f in FIELDS:
                c = original['cells'].get(f)
                status = 'rejected_field_quality_UNKNOWN_FIELD' if c is None else {
                    'VALID': 'valid_native_fact', 'SOURCE_NULL': 'missing_source',
                    'NONRELIANCE': 'dependent_nonreliance_scope_review'
                }.get(c['state'], 'rejected_field_quality_UNKNOWN')
                if row['_context_reason']:
                    status = 'rejected_field_quality_' + row['_context_reason']
                expected_currency = 'USD' if f == 'revenueusd' else original['currency']
                if c is not None and (c.get('role') != FIELDS[f] or c.get('unit') != 'CURRENCY_AMOUNT'
                    or type(c.get('scale_power10')) is not int or c['scale_power10'] != 0
                    or c.get('currency') != expected_currency):
                    status = 'rejected_field_quality_ROLE_UNIT_CURRENCY'
                if c is not None and c['state'] == 'SOURCE_NULL' and c.get('value') is not None:
                    status = 'rejected_field_quality_NULL_VALUE_CONTRADICTION'
                if f != 'revenueusd' and not re.fullmatch('[A-Z]{3}', str(original['currency'])):
                    status = 'rejected_field_quality_UNKNOWN_NATIVE_CURRENCY'
                value = None
                if c is not None and c['state'] == 'VALID':
                    try:
                        if isinstance(c['value'], (bool, float)):
                            raise ValueError('EXACT_DECIMAL_REQUIRED')
                        value = Decimal(c['value'])
                        if not value.is_finite():
                            raise ValueError('FINITE_DECIMAL_REQUIRED')
                    except (ValueError, TypeError, ArithmeticError):
                        status = 'rejected_field_quality_INVALID_NUMBER'
                locator = original['locator'] + ':' + f
                if not locator.startswith('ARTIFICIAL:'):
                    raise ValueError('SYNTHETIC_LOCATOR_REQUIRED')
                cell = dict(value=str(value) if value is not None else None, status=status,
                            assumed_available_at=original['assumed_available_at'],
                            filing_date=original['filing_day'], quality_enum=c['state'] if c else 'UNKNOWN',
                            quality_domain=0, source_ref=dict(parquet_physical_ordinal=locator,
                            cache_source_part_index='ARTIFICIAL_SUPPLIED'))
                row['cells'][f] = cell
                used.append(dict(locator=locator, field=f, clock=original['assumed_available_at'],
                                 known_at=original['known_at'], revision=rev, status=status))
            rows.append(row)
        self.memo[key] = rows, None, used
        return self.memo[key]

    def carrier(self, m, sid):
        rows, error, refs = self.history(m, sid)
        if error:
            return (None, error), refs
        row, state = k.carrier(rows, m)
        if row is not None and row['_context_reason']:
            state = row['_context_reason']
        return (row, state), [r for r in refs if row is not None and r['locator'].startswith(row['_selected_locator'] + ':')]

    def ranks(self, m):
        pool, error, clocks = self.pool(m)
        if error:
            return {}, error, [], clocks
        now, old, refs = {}, {}, []
        for sid in pool:
            now[sid], a = self.carrier(m, sid)
            old[sid], b = self.carrier(m-12, sid)
            refs += [r for r in a+b if r['field'] == 'revenueusd']
        part = k.rank_cohort(now, old, pool)
        # An unknown potential rank member changes every ordinal, unlike legitimate NULL exclusion.
        error = 'HELD_UNKNOWN_RANK_DISTRIBUTION' if any(x['state'] == 'HELD' for x in part.values()) else None
        lag = self.snapshot(m-12)
        if lag:
            clocks += [lag['asof_at'], lag['model_at']]
        return part, error, refs, clocks

    def rdcohort(self, m):
        if m not in self.rd_memo:
            self.rd_memo[m] = self._rdcohort(m)
        return self.rd_memo[m]

    def _rdcohort(self, m):
        pool, error, clocks = self.pool(m)
        if error:
            return {}, error, [], clocks
        histories, refs = {}, []
        for sid in pool:
            rows, herror, used = self.history(m, sid)
            if herror:
                return {}, 'HELD_UNKNOWN_RD_COHORT', refs, clocks
            histories[sid] = rows
            current = [r for r in rows if k.month(r['reportperiod'])+6 == m]
            # Unknown current intensity might change qcut; historical gamma failure does not remove member.
            if len(current) > 1:
                return {}, 'HELD_AMBIGUOUS_RD_COHORT', refs, clocks
            if current:
                row = current[0]
                if row['_context_reason'] or k.structure(row) != 'VALID_CARRIER':
                    return {}, 'HELD_UNKNOWN_RD_COHORT', refs, clocks
                ratio, state = k.ratio_current(row)
                if state.startswith('HELD'):
                    return {}, 'HELD_UNKNOWN_RD_QUANTILE_POOL', refs, clocks
                refs += [r for r in used if r['field'] in ('revenue', 'rnd') and
                         any(z['ordinal'] == r['locator'] for z in k.refs(row, ['revenue', 'rnd']))]
        out = k.rd_cohort(histories, pool, m)
        for item in out:
            if item.get('annual_inputs'):
                consumed = {z['ordinal'] for a in item['annual_inputs'] for z in a['input_cells']}
                _, _, used = self.history(m, item['security_id'])
                refs += [r for r in used if r['locator'] in consumed]
        return {x['security_id']: x for x in out}, None, refs, clocks


def calculate(req, dto):
    if req != request(req['source_id']):
        raise ValueError('EXACT_ADOPTED_PROJECT_REQUEST_REQUIRED')
    ctx = dto if isinstance(dto, Context) else Context(dto)
    dto = ctx.dto
    out, diagnostics = [], []
    seen = set()
    with localcontext() as dc:
        dc.prec = 80
        dc.rounding = ROUND_HALF_EVEN
        for schedule in dto['schedules']:
            m = month(schedule['period_id'])
            signal = clock(schedule['signal_available_at'])
            pool, pool_error, baseclocks = ctx.pool(m)
            if len(schedule['output_members']) != len(set(schedule['output_members'])):
                raise ValueError('DUPLICATE_OUTPUT_MEMBER')
            if any(sid not in pool for sid in schedule['output_members']):
                raise ValueError('OUTPUT_NOT_IN_DECLARED_TARGET_POOL')
            ranks = [ctx.ranks(m-12*i) for i in range(1, 6)] if req['source_id'].endswith('MeanRankRevGrowth') else []
            for sid in schedule['output_members']:
                key = (sid, m)
                if key in seen:
                    raise ValueError('DUPLICATE_OUTPUT_KEY')
                seen.add(key)
                (row, carrier_state), targetrefs = ctx.carrier(m, sid)
                refs = [dict(r, numeric_value_consumed=False, purpose='CURRENT_ANNUAL_CARRIER_CONTROL') for r in targetrefs]
                times = baseclocks[:]
                value, state, reason, detail = None, 'HELD', pool_error, {}
                if reason is None and req['source_id'].endswith('MeanRankRevGrowth'):
                    for part, error, cells, clocks in ranks:
                        refs += cells
                        times += clocks
                        reason = reason or error
                    if reason is None:
                        raw, state, reason = k.weighted_rank([r[0] for r in ranks], sid, carrier_state)
                        value = None if raw is None else str(Decimal(raw.numerator)/Decimal(raw.denominator))
                        detail = dict(exact_rational=None if raw is None else str(raw),
                                      historical_ranks=[r[0].get(sid) for r in ranks])
                elif reason is None:
                    if carrier_state != 'VALID_CARRIER':
                        state = 'HELD' if carrier_state.startswith('HELD') else 'SOURCE_NULL'
                        reason = carrier_state
                    else:
                        base = k.month(row['reportperiod'])+6
                        part, reason, used, clocks = ctx.rdcohort(base)
                        refs += used
                        times += clocks
                        item = part.get(sid)
                        if reason is None:
                            if item is None or item['reportperiod'] != row['reportperiod']:
                                state, reason = 'SOURCE_NULL', 'ANNUAL_ROW_NOT_IN_ORIGINAL_MODEL_COHORT'
                            else:
                                detail = item
                                value = item['value']
                                state = 'FINITE' if value is not None else 'HELD' if item['state'].startswith('HELD') else 'SOURCE_NULL'
                                reason = item['reason']
                        if any(c['status'] == 'dependent_nonreliance_scope_review' for c in row['cells'].values()):
                            value, state, reason = None, 'HELD', 'CURRENT_NONRELIANCE_SCOPE'
                times += [r['clock'] for r in refs if r['clock']] + [r['known_at'] for r in refs]
                latest = max(times, key=clock) if times else None
                if latest and clock(latest) > signal:
                    value, state, reason = None, 'HELD', 'FUTURE_REQUIRED_CONTEXT_CLOCK'
                # The field-level distribution unknown dominates legitimate missing output values.
                if reason and reason.startswith('HELD'):
                    state, value = 'HELD', None
                out.append(dict(source_id=req['source_id'], project_definition_version=req['project_version'],
                    original_definition_version=SOURCE, context_version=VERSION, security_id=sid,
                    period_id=schedule['period_id'], period_convention='YYYYMM',
                    signal_available_at=schedule['signal_available_at'], latest_input_available_at=latest,
                    raw_value=value, value_kind='decimal', unit_basis=req['unit'], value_status=state,
                    reason=reason, direction=None, input_locators=sorted({r['locator'] for r in refs})))
                diagnostics.append(dict(security_id=sid, period_id=schedule['period_id'],
                    carrier_status=carrier_state, input_cells=refs, clocks=times, detail=detail))
    return deepcopy(dict(rows=out, diagnostics=diagnostics, context_version=VERSION,
                equivalence='ADOPTED_NATIVE_PROJECT_NOT_COMPUSTAT_DATASET_EQUIVALENCE',
                origin='ARTIFICIAL', Decimal_precision=80, rounding='ROUND_HALF_EVEN', crosscheck=True))

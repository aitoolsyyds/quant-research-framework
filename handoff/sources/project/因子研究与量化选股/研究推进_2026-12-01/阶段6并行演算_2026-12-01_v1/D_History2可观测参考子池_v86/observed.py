"""Condition the reference distribution while retaining the accepted History2 maths."""
from collections import Counter
from functools import partial
from types import FunctionType


def with_globals(fn, **changes):
    return FunctionType(fn.__code__, {**fn.__globals__, **changes}, fn.__name__,
                        fn.__defaults__, fn.__closure__)


def cell_evidence(cell):
    if cell is None:
        return None
    return {k: cell.get(k) for k in (
        'source_node', 'cutoff', 'field', 'state', 'reason', 'value', 'selection_clock',
        'source_parts', 'version_ordinals', 'version_evidence', 'notice_locators',
        'currency', 'reporting_currency', 'amount_role', 'scale_power10', 'entity_boundary')}


def provenance_flags(cells):
    flags = set()
    for cell in cells:
        if cell is None:
            continue
        field = cell['field']
        state = cell['state']
        if state == 'VALID':
            if cell['value'] <= 0:
                flags.add('KNOWN_NONPOSITIVE:' + field)
        elif state == 'SOURCE_MISSING':
            flags.add('TRUE_SOURCE_NULL:' + field)
        else:
            flags.add('UNRESOLVED:' + field + ':' + cell['reason'])
    return flags


def row_evidence(row):
    if row is None:
        return None
    return dict(reportperiod=row['reportperiod'], fiscalperiod=row['fiscalperiod'],
                cells=row['cells'])


def primary_counts(qualification, financial):
    """The five primary classes partition the complete historical native axis."""
    answer = dict(usable=financial['USABLE'], financial_unresolved=financial['UNRESOLVED'],
                  known_financial_exclusion=financial['KNOWN_EXCLUSION'],
                  qualification_unknown=qualification['UNKNOWN'],
                  qualification_excluded=qualification['EXCLUDED'])
    if sum(answer.values()) != sum(qualification.values()) or (
            sum(financial.values()) != qualification['ELIGIBLE']):
        raise ValueError('OBSERVED_REFERENCE_CENSUS_PARTITION')
    return answer


def supply_type(parent):
    class ObservedSupply(parent):
        def __init__(self, *args, audit, **kwargs):
            super().__init__(*args, **kwargs)
            self.audit = audit
            self.target = None
            self.projected_rd = {}

        def emit(self, kind, key, **data):
            self.audit(dict(kind=kind, anchor=self.period, source_id=self.source, node=key, **data))

        def start(self, key, pool, clocks, lag=None):
            domain = self.p.roster.nodes[key]
            self.emit('REFERENCE_SCOPE', key, qualification=domain['counts'], eligible_count=len(pool),
                      full_axis=len(self.p.roster.positions), own_node=domain['node'], lag_node=lag,
                      lag_own_node=self.p.roster.nodes[lag]['node'] if lag else None,
                      qualification_roster_date=domain['node']['date_key'], reference_clocks=clocks)

        def finish(self, key, pool, classifications, reasons, flags, lag=None, **extra):
            counts = self.p.roster.nodes[key]['counts']
            primary = primary_counts(counts, classifications)
            self.qa[key] = dict(reference_eligible=len(pool), node_qualification=counts, lag=lag,
                                primary_partition=primary, primary_counts_mutually_exclusive=True,
                                financial_reason_counts=dict(reasons),
                                financial_reason_counts_partition_eligible=True,
                                provenance_flags_may_overlap=True, overlapping_provenance_counts=dict(flags), **extra)
            self.emit('REFERENCE_COUNTS', key, **self.qa[key])

        def validate_cell(self, cell, key):
            if cell is None:
                return
            cut = self.math.clock(self.p.roster.nodes[key]['node']['asof_at'])
            if cell['source_node'] != key or self.math.clock(cell['cutoff']) != cut:
                raise ValueError('PROVIDER_CELL_WRONG_HISTORICAL_CUTOFF')
            clock = cell['selection_clock']
            if clock is not None and self.math.clock(clock) > cut:
                raise ValueError('PROVIDER_CELL_FUTURE_AT_OWN_HISTORICAL_CUTOFF')
            if cell['origin'] != self.p.roster.origin or cell['scale_power10'] != 0:
                raise ValueError('PROVIDER_CELL_ORIGIN_OR_SCALE_CONTRADICTION')
            field = cell['field']
            role = 'OFFICIAL_USD_SCALE_0' if field == 'revenueusd' else 'NATIVE_SAME_REPORT_CURRENCY_SCALE_0'
            if cell['amount_role'] != role:
                raise ValueError('PROVIDER_CELL_WRONG_AMOUNT_ROLE')

        def carrier(self, m, sid):
            carrier, refs = super().carrier(m, sid)
            if self.source.endswith(':RDAbility'):
                self.target = (sid, carrier[0]['reportperiod'] if carrier[0] else None)
            self.emit('TARGET_CARRIER', self._key(m), security_id=sid, state=carrier[1],
                      report=row_evidence(carrier[0]))
            return carrier, refs

        def ranks(self, m):
            if m in self.rank_memo:
                return self.rank_memo[m]
            link = self.ranks_by_month[m]
            rank, lag = link['rank'], link['lag']
            now, old = self.snapshot(m), self.snapshot(m-12)
            pool, error, clocks = self.pool(m)
            if error or old is None or self.math.clock(old['asof_at']) > self.math.clock(now['asof_at']):
                result = {}, error or 'HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF', [], clocks
            else:
                clocks += [old['model_at'], old['asof_at']]
                self.start(rank, pool, clocks, lag)
                current, previous, refs = {}, {}, []
                flags = Counter()
                for sid in pool:
                    records = []
                    for item, key, side in zip(self.p.rank_pair(rank, lag, sid),
                                               (rank, lag), (current, previous), strict=True):
                        if item['node'] != key:
                            raise ValueError('RANK_PROVIDER_NODE_MISMATCH')
                        cell = item['cell']
                        self.validate_cell(cell, key)
                        side[sid], used = self._candidate(
                            key, sid, item['carrier'], item['status'],
                            {'revenueusd': cell} if item['carrier'] is not None else None)
                        refs.extend(used)
                        records.append(dict(node=key, reportperiod=item['carrier'], status=side[sid][1],
                                            input=cell_evidence(cell)))
                    member_flags = provenance_flags(r['input'] for r in records)
                    for r in records:
                        if r['input'] is None:
                            member_flags.add('CARRIER:' + r['status'])
                    flags.update(member_flags)
                    self.emit('RANK_MEMBER_INPUT', rank, security_id=sid, pair=records,
                              overlapping_flags=sorted(member_flags))
                self.emit('PRE_MATH_BOUNDARY', rank)
                ranks = self.math.k.rank_cohort(current, previous, pool)
                outcomes = Counter()
                reasons = Counter()
                for sid, item in ranks.items():
                    state = {'FINITE_RANK_INPUT': 'USABLE', 'SOURCE_NULL': 'KNOWN_EXCLUSION',
                             'HELD': 'UNRESOLVED'}[item['state']]
                    outcomes[state] += 1
                    reasons[item['reason'] or 'VALID'] += 1
                    self.emit('RANK_MEMBER_PRIMARY', rank, security_id=sid, primary=state,
                              reason=item['reason'], rank=item['rank'])
                for sid in self.anchor['output_ids']:
                    if sid not in ranks and self.p.roster.slot(rank, sid)['state'] == 'UNKNOWN':
                        ranks[sid] = dict(state='HELD', rank=None, reason='HELD_TARGET_OWN_RANK_QUALIFICATION')
                self.finish(rank, pool, outcomes, reasons, flags, lag)
                result = ranks, None, refs, clocks
            self.rank_memo[m] = result
            return result

        def rd_intensity(self, m, key, sid):
            # D81 owns report candidates, unresolved keys, clock and vintage selection.
            _, carrier = self.p.carrier_period(key, sid)
            if carrier == 'HELD_UNRESOLVED_REPORT_KEY':
                return [], [], 'UNRESOLVED', carrier, []
            periods = self.p.possible_periods(key, sid)
            current = [rp for rp in periods if self.month(rp)+6 == m]
            if not current:
                if not periods and carrier.startswith('HELD'):
                    return [], [], 'UNRESOLVED', carrier, []
                return [], [], 'KNOWN_EXCLUSION', 'NO_VISIBLE_REPORT_FOR_ORIGINAL_RD_COHORT_CONDITIONAL', []
            if len(current) > 1:
                return [], [], 'UNRESOLVED', 'HELD_DUPLICATE_ANNUAL_COHORT_ROWS', [
                    dict(reportperiod=rp) for rp in current]
            rp = current[0]
            cells = {f: self.p.report(key, sid, rp, f) for f in ('revenue', 'rnd')}
            for c in cells.values():
                self.validate_cell(c, key)
            if all(c['state'] == 'VALID' for c in cells.values()):
                if cells['revenue']['currency'] != cells['rnd']['currency'] or (
                        cells['revenue']['entity_boundary'] != cells['rnd']['entity_boundary']):
                    raise ValueError('RD_NATIVE_CURRENCY_OR_ENTITY_CONTRADICTION')
            row, used = self._row(key, sid, rp, cells)
            state = self.math.k.structure(row)
            audit = [dict(reportperiod=rp, fiscalperiod=row['fiscalperiod'],
                          cells={f: cell_evidence(c) for f, c in cells.items()})]
            if state != 'VALID_CARRIER':
                return [], used, 'UNRESOLVED', state, audit
            fields = [self.math.k.cell_value(row, f) for f in ('revenue', 'rnd')]
            if any(reason.startswith('HELD') for _, reason in fields):
                return [], used, 'UNRESOLVED', 'HELD_CURRENT_RD_INTENSITY_INPUT', audit
            if any(value is None or value <= 0 for value, _ in fields):
                return [], used, 'KNOWN_EXCLUSION', 'SOURCE_NULL_NONPOSITIVE_OR_MISSING_CURRENT_RD_INTENSITY', audit
            return [row], used, 'USABLE', 'VALID', audit

        def rdcohort(self, m):
            key = self._key(m)
            if key not in self.anchor['candidate_rd_cohorts']:
                raise ValueError('EXACT_DECLARED_RD_COHORT')
            sid, intended_report = self.target
            if m not in self.projected_rd:
                pool, error, clocks = self.pool(m)
                if error:
                    return {}, error, [], clocks
                self.start(key, pool, clocks)
                histories, disposition, refs = {}, {}, []
                outcomes = Counter()
                reasons = Counter()
                flags = Counter()
                for member in pool:
                    rows, used, primary, reason, cells = self.rd_intensity(m, key, member)
                    if rows:
                        histories[member] = rows
                    disposition[member] = (primary, reason)
                    refs.extend(used)
                    outcomes[primary] += 1
                    reasons[reason] += 1
                    member_flags = provenance_flags(c for report in cells for c in report.get('cells', {}).values())
                    if not member_flags and primary != 'USABLE':
                        member_flags.add('CARRIER_OR_CONTEXT:' + reason)
                    flags.update(member_flags)
                    self.emit('RD_MEMBER_INPUT', key, security_id=member, primary=primary,
                              reason=reason, candidates=cells, overlapping_flags=sorted(member_flags))
                self.emit('PRE_MATH_BOUNDARY', key)
                # Reuse precisely the original qcut. Defer regression until the
                # current output target is known; peer regression cannot change bins.
                def defer_case(rows, target):
                    return dict(state='DEFERRED_TARGET_OLS', value=None)
                cut = with_globals(self.math.k.rd_cohort, rd_case=defer_case)
                cases = {a['security_id']: a for a in cut(histories, tuple(histories), m)}
                if cases.keys() != histories.keys():
                    raise ValueError('RD_OBSERVABLE_MEMBERS_MISMATCH')
                for member, item in cases.items():
                    self.emit('RD_MEMBER_BIN', key, security_id=member, bin=item['bin'])
                self.finish(key, pool, outcomes, reasons, flags,
                            rd_tercile_counts={str(b): n for b, n in Counter(
                                r['bin'] for r in cases.values()).items()})
                self.projected_rd[m] = cases, disposition, refs, clocks
            cases, disposition, shared, clocks = self.projected_rd[m]
            refs = list(shared)
            item = cases.get(sid)
            if item is None:
                eligible = self.p.roster.slot(key, sid)['state']
                primary, reason = disposition.get(sid, (None, None))
                if primary == 'UNRESOLVED' or eligible == 'UNKNOWN':
                    item = dict(reportperiod=intended_report, bin=None, value=None, state='HELD',
                                reason=reason or 'HELD_TARGET_OWN_RD_COHORT_QUALIFICATION')
                elif primary == 'KNOWN_EXCLUSION' and reason != 'NO_VISIBLE_REPORT_FOR_ORIGINAL_RD_COHORT_CONDITIONAL':
                    item = dict(reportperiod=intended_report, bin=None, value=None, state='SOURCE_NULL',
                                reason=reason)
            elif item['bin'] == 3:
                rows, error, used = self.history(m, sid)
                if error:
                    item = dict(item, state='HELD', value=None, reason=error)
                    refs.extend(used)
                else:
                    self.emit('RD_TARGET_WINDOW_INPUT', key, security_id=sid,
                              reportperiod=item['reportperiod'], rows=[row_evidence(r) for r in rows])
                    self.emit('PRE_MATH_BOUNDARY', key)
                    target = next((r for r in rows if r['reportperiod'] == item['reportperiod']), None)
                    if target is None:
                        raise ValueError('RD_TARGET_COHORT_WINDOW_MISMATCH')
                    calc = self.math.k.rd_case(rows, target)
                    consumed = {z['ordinal'] for a in calc['annual_inputs'] for z in a['input_cells']}
                    refs.extend(r for r in used if r['locator'] in consumed)
                    item = dict(item, **calc, reason=None if calc['value'] is not None else calc['state'])
                self.memo.clear()
            if item is not None:
                self.emit('RD_TARGET_OUTCOME', key, security_id=sid, reason=item['reason'],
                          state=item['state'], gammas=item.get('gammas', []))
            return {sid: item} if item is not None else {}, None, refs, clocks

    return ObservedSupply


def calculate_observed(engine, provider, plan, math, versions, strict_refs, audit,
                       checkpoint=None, **options):
    if set(versions) != set(engine.SOURCES) or any(type(v) is not str or not v for v in versions.values()):
        raise ValueError('EXACT_NONEMPTY_VARIANT_KEYS')
    supply = partial(supply_type(engine.Supply), audit=audit)
    calculate = with_globals(engine.calculate, Supply=supply)

    def attach(row):
        source, period = row['source_id'], row['period_id']
        return dict(row, variant_key=versions[source], context_version='D86_OBSERVED_REFERENCE_C68',
                    strictD84result_ref=dict(strict_refs[period], key={k: row[k] for k in (
                        'source_id', 'period_id', 'security_id', 'signal_available_at')}))

    def commit(period, rows):
        if checkpoint is not None:
            checkpoint(period, [attach(row) for row in rows if row['period_id'] == period])

    rows, accounting = calculate(provider, plan, math, checkpoint=commit, **options)
    return [attach(row) for row in rows], accounting

"""Condition the reference distribution while retaining the accepted History2 maths."""
from collections import Counter
from fractions import Fraction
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
        'currency', 'reporting_currency', 'amount_role', 'scale_power10', 'entity_boundary',
        'preceding_field_state', 'preceding_field_reason', 'underlying_selection_clock',
        'untimed_notice_evidence', 'timing_gap_scope')}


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
        elif (state in ('REJECTED_QUALITY', 'REJECTED_NONRELIANCE')
              and cell['reason'] != 'DEPENDENT_NONRELIANCE_SCOPE_REVIEW'):
            flags.add(f"KNOWN_REJECTED:{field}:{cell['reason']}")
        else:
            flags.add(f"UNRESOLVED:{field}:{cell['reason']}")
        if cell.get('preceding_field_state'):
            previous = dict(cell, state=cell['preceding_field_state'],
                            reason=cell['preceding_field_reason'], preceding_field_state=None)
            # Positive original values are intentionally not restored from a held cell.
            if previous['state'] != 'VALID':
                flags.update(provenance_flags([previous]))
    return flags


def financial_primary(flags, state):
    if state == 'USABLE':
        return state
    if state == 'UNRESOLVED' or any(f.startswith('UNRESOLVED:') for f in flags):
        return 'UNRESOLVED'
    if any(f.startswith('KNOWN_REJECTED:') for f in flags):
        return 'KNOWN_REJECTED'
    if any(f.startswith(('TRUE_SOURCE_NULL:', 'CARRIER:SOURCE_NULL_PROVEN')) for f in flags):
        return 'TRUE_SOURCE_NULL'
    if any(f.startswith('KNOWN_NONPOSITIVE:') for f in flags):
        return 'KNOWN_NONPOSITIVE'
    return 'KNOWN_FORMULA_EXCLUSION'


def row_evidence(row):
    if row is None:
        return None
    return dict(reportperiod=row['reportperiod'], fiscalperiod=row['fiscalperiod'],
                cells=row['cells'])


def primary_counts(qualification, financial):
    """The five primary classes partition the complete historical native axis."""
    answer = dict(usable=financial['USABLE'], financial_unresolved=financial['UNRESOLVED'],
                  true_source_null=financial['TRUE_SOURCE_NULL'],
                  known_nonpositive=financial['KNOWN_NONPOSITIVE'],
                  known_rejected=financial['KNOWN_REJECTED'],
                  known_formula_exclusion=financial['KNOWN_FORMULA_EXCLUSION'],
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
                                provenance_flags_may_overlap=True, overlapping_provenance_counts=dict(flags),
                                usable_over_eligible_exact=str(Fraction(primary['usable'], len(pool))) if pool else None,
                                usable_coverage_numerator=primary['usable'], usable_coverage_denominator=len(pool),
                                additional_coverage_threshold=None, **extra)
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
                flags_by_member = {}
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
                    flags_by_member[sid] = member_flags
                    self.emit('RANK_MEMBER_INPUT', rank, security_id=sid, pair=records,
                              overlapping_flags=sorted(member_flags))
                self.emit('PRE_MATH_BOUNDARY', rank)
                ranks = self.math.k.rank_cohort(current, previous, pool)
                outcomes = Counter()
                reasons = Counter()
                for sid, item in ranks.items():
                    status = item['state']
                    member_flags = flags_by_member[sid]
                    if status == 'FINITE_RANK_INPUT':
                        state = financial_primary(member_flags, 'USABLE')
                    elif status == 'SOURCE_NULL' or (status == 'HELD' and
                            str(item['reason']).startswith(('HELD_INPUT_rejected_field_quality_',
                                                            'HELD_INPUT_rejected_field_domain_')) and
                            not any(f.startswith('CARRIER:HELD') for f in member_flags)):
                        state = financial_primary(member_flags, 'EXCLUDED')
                    else:
                        state = 'UNRESOLVED'
                    outcomes[state] += 1
                    reasons[item['reason'] or 'VALID'] += 1
                    self.emit('RANK_MEMBER_PRIMARY', rank, security_id=sid, primary=state,
                              reason=item['reason'], rank=item['rank'])
                for sid in self.anchor['output_ids']:
                    if sid not in ranks and self.p.roster.slot(rank, sid)['state'] == 'UNKNOWN':
                        ranks[sid] = dict(state='HELD', rank=None, reason='HELD_TARGET_OWN_RANK_QUALIFICATION')
                self.finish(rank, pool, outcomes, reasons, flags, lag,
                            mathematical_minimum=dict(ordinal_finite_observations=1,
                                target_requires_all_five_own_ranks=True))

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
                if not periods and carrier == 'SOURCE_NULL_PROVEN_NO_ANNUAL_CARRIER':
                    return [], [], 'TRUE_SOURCE_NULL', carrier, []
                return [], [], 'KNOWN_FORMULA_EXCLUSION', 'NO_VISIBLE_REPORT_FOR_ORIGINAL_RD_COHORT_CONDITIONAL', []
            if len(current) > 1:
                return [], [], 'UNRESOLVED', 'HELD_DUPLICATE_ANNUAL_COHORT_ROWS', [
                    dict(reportperiod=rp) for rp in current]
            rp = current[0]
            cells = {f: self.p.report(key, sid, rp, f) for f in ('revenue', 'rnd')}
            for c in cells.values():
                self.validate_cell(c, key)
            cells = self.p.check_native_rd_pair(sid, cells)
            row, used = self._row(key, sid, rp, cells)
            state = self.math.k.structure(row)
            audit = [dict(reportperiod=rp, fiscalperiod=row['fiscalperiod'],
                          cells={f: cell_evidence(c) for f, c in cells.items()})]
            if state != 'VALID_CARRIER':
                return [], used, 'UNRESOLVED', state, audit
            fields = [self.math.k.cell_value(row, f) for f in ('revenue', 'rnd')]
            flags = provenance_flags(cells.values())
            if any(reason.startswith('HELD') for _, reason in fields):
                known = all(not reason.startswith('HELD') or reason.startswith((
                               'HELD_INPUT_rejected_field_quality_', 'HELD_INPUT_rejected_field_domain_'))
                            for _, reason in fields)
                state = financial_primary(flags, 'EXCLUDED' if known else 'UNRESOLVED')
                return [], used, state, 'HELD_CURRENT_RD_INTENSITY_INPUT', audit
            if any(value is None or value <= 0 for value, _ in fields):
                state = financial_primary(flags, 'EXCLUDED')
                return [], used, state, 'SOURCE_NULL_NONPOSITIVE_OR_MISSING_CURRENT_RD_INTENSITY', audit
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
                            mathematical_minimum=dict(qcut_third_bin_requires_at_least_two_distinct_intensities=True,
                                qcut_edges_deduplicated=True, ols_valid_pairs_after_last_eight=6,
                                frequency_contiguous_annual_positions=6),
                            rd_tercile_counts={str(b): n for b, n in Counter(
                                r['bin'] for r in cases.values()).items()})
                self.projected_rd[m] = cases, disposition, refs, clocks
            cases, disposition, shared, clocks = self.projected_rd[m]
            refs = list(shared)
            item = cases.get(sid)
            if item is None:
                eligible = self.p.roster.slot(key, sid)['state']
                primary, reason = disposition.get(sid, (None, None))
                if primary in ('UNRESOLVED', 'KNOWN_REJECTED') or eligible == 'UNKNOWN':
                    item = dict(reportperiod=intended_report, bin=None, value=None, state='HELD',
                                reason=reason or 'HELD_TARGET_OWN_RD_COHORT_QUALIFICATION')
                elif primary in ('TRUE_SOURCE_NULL', 'KNOWN_NONPOSITIVE'):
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
        return dict(row, variant_key=versions[source], context_version='D87_CONDITIONAL_SUBPOOL_CUTOFF_PROVIDER_V2',
                    strictD84result_ref=dict(strict_refs[period], key={k: row[k] for k in (
                        'source_id', 'period_id', 'security_id', 'signal_available_at')}))

    def commit(period, rows):
        if checkpoint is not None:
            checkpoint(period, [attach(row) for row in rows if row['period_id'] == period])

    rows, accounting = calculate(provider, plan, math, checkpoint=commit, **options)
    return [attach(row) for row in rows], accounting

"""Small D81 supply delta for cutoff-scoped notice uncertainty and native RD pairs."""
from collections import defaultdict
from datetime import date
from zoneinfo import ZoneInfo

NY = ZoneInfo('America/New_York')
NATIVE_FIELDS = ('revenue', 'rnd')


def provider_type(base):
    class CutoffHistoryProvider(base):
        def __init__(self, core, roster, sessions, master, routes, notice_candidates):
            super().__init__(core, roster, sessions, master, routes, notice_candidates)
            unresolved = {sid: set(ids) for sid, ids in self.unresolved_notices.items()}
            self.timing_gaps = defaultdict(list)
            for note in self.notices:
                sid = note['snapshot_notice_native_id']
                ref = note['source_csv_record_number']
                if sid is None:
                    continue
                raw = note['source_fields'].get('filing_date')
                try:
                    filing_day = date.fromisoformat(raw)
                except (TypeError, ValueError):
                    filing_day = None
                if ref not in unresolved.get(sid, ()) and (filing_day is None or filing_day < sessions[0][-1]):
                    continue
                self.timing_gaps[sid].append(dict(
                    locator=f'D55:NOTICE:{ref}', filing_day=filing_day,
                    filing_day_raw=raw, reported_periods=note['source_fields'].get('affected_periods'),
                    reported_concepts=note['source_fields'].get('affected_concepts')))
            # Keep D81's mapped notice stream and remove only its unscoped timing fallback.
            self.unresolved_notices.clear()

        def report(self, key, sid, rp, field):
            cell = super().report(key, sid, rp, field)
            if not self.timing_gaps.get(sid) or not cell['version_ordinals']:
                return cell
            cutoff_day = self.c.h.aware(self._node(key)['asof_at']).astimezone(NY).date()
            selected = set(cell['version_ordinals'])
            selected_rows = [r for r in self.rows[sid].get(rp, ()) if r['ordinal'] in selected]
            if not selected_rows:
                return cell  # An existing unresolved report stays unresolved with its original evidence.
            affected = []
            for note in self.timing_gaps[sid]:
                filing_day = note['filing_day']
                if filing_day is not None and filing_day >= cutoff_day:
                    # Under strictly next-XNAS-close, even a filing on the cutoff day cannot be known yet.
                    continue
                if filing_day is None or any(r['filing'] is None or r['filing'] < filing_day for r in selected_rows):
                    affected.append(note)
            if not affected:
                return cell
            has_unknown_day = any(a['filing_day'] is None for a in affected)
            reason = ('UNRESOLVED_NONRELIANCE_FILING_DAY' if has_unknown_day
                      else 'UNRESOLVED_NONRELIANCE_NEXT_SESSION_CLOCK')
            return dict(cell, value=None, state='HELD_UNKNOWN', reason=reason,
                preceding_field_state=cell['state'], preceding_field_reason=cell['reason'],
                underlying_selection_clock=cell['selection_clock'], selection_clock=None,
                notice_locators=sorted(set(cell['notice_locators']) | {a['locator'] for a in affected}),
                untimed_notice_evidence=affected,
                timing_gap_scope='DIRECT_NATIVE_SELECTED_REPORT_FIELD_SCOPE_UNPROVED')

        def check_native_rd_pair(self, sid, cells):
            rev, rnd = (cells[f] for f in NATIVE_FIELDS)
            if any(c['state'] != 'VALID' for c in (rev, rnd)):
                return cells
            def source_tuple(c):
                versions = c['version_evidence']
                ords, parts = c['version_ordinals'], c['source_parts']
                if len(versions) != 1 or len(ords) != 1 or len(parts) != 1:
                    return None
                v = versions[0]
                if (type(ords[0]) is not int or ords[0] < 0 or not parts[0] or v['ordinal'] != ords[0]
                        or v['decoded_native_id'] != sid or v['candidate_native_id'] != sid
                        or v['binding_state'] != 'BOUND_CANDIDATE_CLOCKED'
                        or v['origin'] != self.roster.origin or c['origin'] != self.roster.origin
                        or c['currency'] != c['reporting_currency'] or c['currency'] != v['currency']
                        or c['currency'] is None or c['scale_power10'] != 0
                        or c['amount_role'] != 'NATIVE_SAME_REPORT_CURRENCY_SCALE_0'
                        or c['entity_boundary'] is None or c['entity_boundary'] != v['entity_boundary']
                        or not c['selection_clock'] or not v['model_clock'] or self.c.h.aware(c['selection_clock']) !=
                           self.c.h.aware(v['model_clock'])):
                    return None
                return (ords[0], parts[0], c['currency'], c['entity_boundary'], c['source_node'], c['cutoff'],
                        self.c.h.aware(c['selection_clock']))
            left, right = source_tuple(rev), source_tuple(rnd)
            if left is not None and left == right:
                return cells
            reason = 'UNRESOLVED_RD_NATIVE_SAME_REPORT_VINTAGE_UNIT_PROOF'
            return dict(cells, **{f: dict(cells[f], value=None, state='HELD_UNKNOWN', reason=reason,
                                      preceding_field_state=cells[f]['state'],
                                      preceding_field_reason=cells[f]['reason'])
                                 for f in NATIVE_FIELDS})

        def rd_rows(self, key, sid):
            packet = super().rd_rows(key, sid)
            return dict(packet, rows=tuple(dict(r, cells=self.check_native_rd_pair(sid, r['cells']))
                                           for r in packet['rows']))

    return CutoffHistoryProvider

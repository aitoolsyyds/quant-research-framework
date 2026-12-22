"""Restore C47 monthly callbacks from typed supply facts, never calculate a factor."""
from pathlib import Path
from datetime import datetime
import hashlib
import json
import pyarrow as pa
import pyarrow.parquet as pq


class MonthlySupply:
    def __init__(self, cells, counts, context):
        self.context = context
        self.ids = context['native_axis']
        self.calendar = context['calendar']
        self.index = {p: i for i, p in enumerate(self.ids)}
        self.cells = {}
        self.counts = {}
        for r in cells:
            key = (r['native_id'], r['month_index'])
            if key in self.cells or r['native_id'] not in self.index:
                raise ValueError('DUPLICATE_OR_UNKNOWN_CELL')
            if r['period_id'] != self.calendar[r['month_index']]['period_id']:
                raise ValueError('MONTH_AXIS_MISMATCH')
            self.cells[key] = r
        for r in counts:
            if r['native_id'] in self.counts or r['native_id'] not in self.index:
                raise ValueError('DUPLICATE_OR_UNKNOWN_COUNT')
            self.counts[r['native_id']] = r
        expected = {(p, t) for p in self.ids for t in range(len(self.calendar))}
        if set(self.cells) != expected or set(self.counts) != set(self.ids):
            raise ValueError('COMPLETE_SUPPLY_KEYSET_REQUIRED')

    def leaf(self, native_id, t, field):
        r = self.cells[native_id, t]
        if field == 'price_index':
            return (r['price_value'], r['price_state'], iso(r['price_callback_clock']),
                    (r['price_source_ordinal'], 'closeadj_calendar_endpoint'))
        if field == 'monthly_volume':
            locator = ((r['volume_locator_month'], r['volume_status'])
                       if r['volume_record_present'] else ('NO_PREPARED_VOLUME_MONTH', t))
            return r['volume_value'], r['volume_state'], iso(r['volume_callback_clock']), locator
        return None, 'UNKNOWN_UNIT', self.calendar[t]['input_ready_at'], ('UNBOUND_MONTH_ROLE', field)

    def count(self, native_id, t):
        r = self.counts[native_id]
        lowloc = ((r['lower_source_ordinal'], 'NATIVE_OBSERVED_MONTH_COUNT_LOWER_BOUND')
                  if r['lower_source_ordinal'] is not None else None)
        return (r['observed_count_lower'], r['observed_count_upper'], iso(r['lower_callback_clock']),
                dict(lower_locator=lowloc, upper_source_date=r['upper_source_min_date'],
                     upper_source_pin=self.context['security_index_pin']))

    def bind(self, context):
        """Attach to an existing C47-compatible REAL context with identical scope."""
        if context.ids != self.ids or context.cal != self.calendar or context.freq != 'monthly':
            raise ValueError('EXACT_MONTHLY_CONTEXT_REQUIRED')
        if context.input_refs != self.context['source_refs']:
            raise ValueError('MONTHLY_COMMON_SOURCE_REFS_REQUIRED')
        if context.schedules != {self.context['schedule']['period_id']: self.context['schedule']}:
            raise ValueError('FIXED_SCOPE_SCHEDULE_REQUIRED')
        context.leaf_provider = self.leaf
        context.count_provider = self.count
        return context


def iso(value):
    return value.isoformat(timespec='seconds') if isinstance(value, datetime) else value


def load(root):
    root = Path(root)
    # No original readset or factor-result access; each sidecar object SHA+decode from one buffer.
    manifest = json.loads((root / 'supply_manifest.json').read_bytes())
    obj = {}
    for name, pin in manifest['artifacts'].items():
        with (root / name).open('rb') as f:
            raw = f.read(pin['bytes'] + 1)
        if len(raw) != pin['bytes'] or hashlib.sha256(raw).hexdigest() != pin['sha256']:
            raise ValueError('SIDECAR_PIN_DRIFT:' + name)
        obj[name] = (pq.read_table(pa.BufferReader(raw)).to_pylist()
                     if name.endswith('.parquet') else json.loads(raw))
    return MonthlySupply(obj['monthly_cells.parquet'], obj['native_counts.parquet'],
                         obj['monthly_common_context.json'])

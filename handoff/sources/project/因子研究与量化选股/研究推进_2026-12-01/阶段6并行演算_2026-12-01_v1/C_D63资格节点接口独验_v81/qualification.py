"""Bind frozen v2.1 rules to already projected evidence, with no implicit file reads."""
from datetime import datetime, timedelta
import io
import json
from pathlib import Path
from types import MappingProxyType, ModuleType, SimpleNamespace


def aware(value):
    when = datetime.fromisoformat(value)
    if when.utcoffset() is None:
        raise ValueError('timezone-aware clock required')
    return when


def checked_history_edge(rank, lag):
    if rank['domain'] != lag['domain'] or aware(lag['asof_at']) > aware(rank['asof_at']):
        return 'HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF'
    return None


class SuppliedPath:
    """A path reference whose only readable content is its supplied JSON."""
    def __init__(self, path, texts):
        self.path = Path(path)
        self.texts = texts

    def __truediv__(self, value):
        return SuppliedPath(self.path / value, self.texts)

    def __str__(self):
        return str(self.path)

    def __fspath__(self):
        return str(self.path)

    def read_text(self):
        return self.texts[str(self.path)]


def bind_engine(engine_code, predicate_code, canonical_path, canonical, projected, calendar_bytes, raw_paths):
    """Reuse HistoricalUniverse.__init__/query_at without global IO monkeypatches."""
    import pandas as pd

    rule = ModuleType('legacy_v2_rule')
    exec(compile(predicate_code, '<frozen v2 predicate>', 'exec'), rule.__dict__)
    standard_import = __import__

    def only_legacy(name, *args, **kwargs):
        if name == 'legacy_v2_rule':
            return rule
        return standard_import(name, *args, **kwargs)

    engine = ModuleType('d63_v21_universe')
    engine.__file__ = str(Path(canonical_path).parent.parent / 'engine.py')
    from builtins import __dict__ as builtins
    engine.__dict__['__builtins__'] = dict(builtins, __import__=only_legacy)
    # The original module resolves parent[3] on import, but reads no files until __init__.
    exec(compile(engine_code, '<frozen qualification query>', 'exec'), engine.__dict__)
    source_root = Path(canonical_path).parent.parent
    derived = source_root / 'derived'
    tables = projected['tables']
    small = projected['small_json']
    if set(tables) | set(small) != set(raw_paths):
        raise ValueError('incomplete or unexpected prepared qualification sources')
    if canonical['datasets']['security_master'] != raw_paths['security_master_native.csv']['path']:
        raise ValueError('security master differs from canonical interface')
    for name, p in raw_paths.items():
        if str(derived / name) != p['path']:
            raise ValueError('incompatible prepared source root')
    payload = {canonical_path:json.dumps(canonical)}
    payload.update({str(derived / name):json.dumps(part) for name,part in small.items()})
    payload = MappingProxyType(payload)
    engine.SOURCE = SuppliedPath(source_root,payload)
    engine.ENTRY = SuppliedPath(canonical_path,payload)
    used = set()

    def prepared_csv(path):
        original = str(path)
        name = Path(original).name
        if name not in tables or original != raw_paths[name]['path'] or name in used:
            raise ValueError(f'unexpected or repeated qualification CSV access: {original}')
        used.add(name)
        rows = tables[name]
        fields = set(raw_paths[name]['fields']) | {'_source_line','_source_path'}
        for line,row in enumerate(rows,2):
            if set(row) != fields or row['_source_line'] != line or row['_source_path'] != original:
                raise ValueError(f'prepared physical row lineage mismatch: {original}:{line}')
        return rows

    def only_calendar(path):
        if str(path) != canonical['calendar']['path'] or 'calendar' in used:
            raise ValueError(f'unexpected or repeated calendar access: {path}')
        used.add('calendar')
        return pd.read_csv(io.BytesIO(calendar_bytes),compression='gzip')

    engine.read_csv = prepared_csv
    engine.pd = SimpleNamespace(read_csv=only_calendar,to_datetime=pd.to_datetime,
                                Timestamp=pd.Timestamp,DataFrame=pd.DataFrame,array=pd.array)
    backend = engine.HistoricalUniverse()
    if used != set(tables) | {'calendar'}:
        raise ValueError('frozen constructor did not consume expected inputs')
    return backend


class Qualification:
    """Serve full date-state rosters. Selected output names never enter queries."""
    def __init__(self, backend, *, origin, source_pins):
        if origin not in ('ARTIFICIAL','REAL'):
            raise ValueError('unknown roster origin')
        self.backend = backend
        self.source_pins = source_pins
        self.origin = origin
        self.native_axis = tuple(int(r['permaticker']) for r in backend.master)
        if not self.native_axis or len(set(self.native_axis)) != len(self.native_axis):
            raise ValueError('invalid full namespace')
        if origin == 'REAL' and len(self.native_axis) != 21052:
            raise ValueError('real canonical native axis must contain all 21052 classes')
        self.master_lines = tuple(r['_source_line'] for r in backend.master)
        self.session_close = dict(zip(backend.session_dates, backend.calendar['close'], strict=True))

    def query_state(self, day):
        """Actual frozen date classification, independent of any selected output IDs."""
        frame = self.backend.query_at(day)
        if tuple(int(v) for v in frame.permaticker) != self.native_axis:
            raise ValueError('qualification dropped, duplicated or reordered candidates')
        if frame.label_availability_filters_membership.any() or frame.unconditional_current_exchange_backfill.any():
            raise ValueError('qualification includes forbidden label or current-exchange filter')
        if frame.strict_known_at_proven.any() or (frame.eligible & frame.eligibility_unknown).any():
            raise ValueError('invalid conditional eligibility or clock claim')
        return frame

    def for_node(self, node, *, consumer_asof=None, frame=None):
        if node['domain'] != 'XNAS_COMMON_NATIVE_V2_1' or not node['is_XNAS_roster']:
            raise ValueError('node needs its own native market evidence, not XNAS roster')
        if (node.get('actual_published_at') is not None or node.get('actual_available_at') is not None):
            raise ValueError('unproven actual eligibility timestamps')
        asof = aware(node['asof_at'])
        known = aware(node['known_at_model']) if node['known_at_model'] is not None else None
        cutoff = min(asof,aware(consumer_asof)) if consumer_asof else asof
        earliest = self.session_close[node['date_key']]
        if node['policy'] == 'A66_A67_FIRST_NEXT_XNAS_SESSION_CLOSE_PLUS_ONE_CONDITIONAL':
            earliest += timedelta(seconds=1)
        if frame is None:
            frame = self.query_state(node['date_key'])
        elif set(frame.decision_date) != {node['date_key']} or tuple(frame.permaticker) != self.native_axis:
            raise ValueError('prepared state belongs to a different date or native axis')
        reason = ('HELD_UNKNOWN_QUALIFICATION_CLOCK' if known is None
                  else 'HELD_QUALIFICATION_CLOCK_BEFORE_POLICY' if known < earliest
                  else 'HELD_FUTURE_QUALIFICATION_CLOCK' if known > cutoff
                  else None)
        candidates = []
        for i,row in enumerate(frame.itertuples(index=False)):
            state = 'ELIGIBLE' if row.eligible else 'UNKNOWN' if row.eligibility_unknown else 'EXCLUDED'
            locators = {'master_line':self.master_lines[i],'life_line':int(row.life_source_line)}
            for k,source in [('exchange_line',row.exchange_interval_source_line),('sic_line',row.sic_interval_source_line)]:
                if isinstance(source,int) or hasattr(source,'__index__'):
                    locators[k] = int(source)
            candidates.append(dict(native_security_id=int(row.permaticker),state=state,
                                   reason=row.eligibility_reason,locators=locators,
                                   transition_adjacent=row.transition_adjacent_session_uncertainty))
        return dict(node=node['key'], date=node['date_key'], policy=node['policy'], origin=self.origin,
                    complete_candidate_census=True, reason=reason, modeled_known_at=node['known_at_model'],
                    actual_published_at=None, actual_available_at=None, candidates=candidates,
                    eligible=[r['native_security_id'] for r in candidates if r['state']=='ELIGIBLE'],
                    excluded=[r['native_security_id'] for r in candidates if r['state']=='EXCLUDED'],
                    unknown=[r['native_security_id'] for r in candidates if r['state']=='UNKNOWN'],
                    roster_consumable=reason is None, source_pins=self.source_pins)

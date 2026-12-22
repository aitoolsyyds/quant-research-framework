"""Bind frozen v2.1 rules to already projected evidence, with no implicit file reads."""
from datetime import date, datetime, timedelta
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


DAY_POLICY = 'C47_NODE_OWN_XNAS_SESSION_CLOSE_CONDITIONAL_DATE_STATE'
HISTORY_POLICY = 'D24_C68_MONTHEND_MEMBERSHIP_FINANCIAL_ASOF_STRICT_NEXT_CLOSE'
DELAYED_POLICY = 'A66_A67_FIRST_NEXT_XNAS_SESSION_CLOSE_PLUS_ONE_CONDITIONAL'
MARKET_POLICY = 'NATIVE_V2_OWN_MONTH_COMPLETE_CENSUS_LAST_SESSION_NEXT_CLOSE'
XNAS_DOMAIN = 'XNAS_COMMON_NATIVE_V2_1'
MARKET_DOMAIN = 'NATIVE_FULL_MARKET_REFERENCE_NOT_XNAS_FILTER'
NODE_FIELDS = {
    'key', 'domain', 'date_key', 'observation', 'asof_at', 'known_at_model',
    'policy', 'is_XNAS_roster', 'actual_published_at', 'actual_available_at',
}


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
    def __init__(self, backend, *, origin, source_pins, trusted_nodes):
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
        self.next_day = dict(zip(backend.session_dates[:-1], backend.session_dates[1:], strict=True))
        self.month_end = {d.replace('-', '')[:6]:d for d in backend.session_dates}
        self._nodes = {}
        self._last_state = None
        for supplied in trusted_nodes:
            node = self._validate_plan_node(supplied)
            if node['key'] in self._nodes:
                raise ValueError('duplicate trusted qualification node')
            self._nodes[node['key']] = MappingProxyType(node)
        if not self._nodes:
            raise ValueError('trusted qualification node plan is empty')

    def _validate_plan_node(self, supplied):
        node = dict(supplied)
        if set(node) != NODE_FIELDS or node['actual_published_at'] is not None or node['actual_available_at'] is not None:
            raise ValueError('invalid trusted qualification node fields or actual timing claim')
        role, _, slot = node['key'].partition(':')
        if role == 'DAY':
            day = date.fromisoformat(slot).isoformat()
            if day != slot:
                raise ValueError('noncanonical daily node key')
            observation = day
            known = asof = self.session_close[day]
            domain, policy = XNAS_DOMAIN, DAY_POLICY
        elif role in ('HISTORY', 'DELAYED', 'BETA'):
            observation = self.month_end[slot]
            next_day = self.next_day[observation]
            next_close = self.session_close[next_day]
            if role == 'HISTORY':
                day = observation
                known, asof = self.session_close[observation], next_close
                domain, policy = XNAS_DOMAIN, HISTORY_POLICY
            elif role == 'DELAYED':
                day = next_day
                known = asof = next_close + timedelta(seconds=1)
                domain, policy = XNAS_DOMAIN, DELAYED_POLICY
            else:
                day = observation
                known = asof = next_close
                domain, policy = MARKET_DOMAIN, MARKET_POLICY
        else:
            raise ValueError('unknown trusted qualification node key or use')
        if (node['domain'], node['policy'], node['date_key'], node['observation'],
                node['is_XNAS_roster'], aware(node['asof_at'])) != (
                domain, policy, day, observation, domain == XNAS_DOMAIN, asof):
            raise ValueError('trusted qualification node policy, date or asof mismatch')
        if node['known_at_model'] is not None and aware(node['known_at_model']) != known:
            raise ValueError('trusted qualification node modeled clock mismatch')
        return node

    def _validate_frame(self, frame, day):
        if tuple(frame.permaticker) != self.native_axis or set(frame.decision_date) != {day}:
            raise ValueError('qualification frame date or full native axis mismatch')
        if tuple(frame.security_id) != tuple(f'SHARADAR:{i}' for i in self.native_axis):
            raise ValueError('qualification frame native identity changed')
        flags = ('eligible','eligibility_unknown','label_availability_filters_membership',
                 'unconditional_current_exchange_backfill','strict_known_at_proven')
        if any(str(frame[c].dtype) not in ('bool','boolean') or frame[c].isna().any() for c in flags):
            raise ValueError('qualification state flags must be known booleans')
        if frame.label_availability_filters_membership.any() or frame.unconditional_current_exchange_backfill.any():
            raise ValueError('qualification includes forbidden label or current-exchange filter')
        if frame.strict_known_at_proven.any() or (frame.eligible & frame.eligibility_unknown).any():
            raise ValueError('invalid conditional eligibility or clock claim')
        if (set(frame.clock_precision) != {'DATE_ONLY_EXPLICIT_NO_INSTANT_CLAIM'}
                or set(frame.decision_at) != {''}
                or set(frame.known_at_status) != {'CONDITIONAL_DATE_STATE_RECONSTRUCTION_NOT_STRICT_RELEASE_PIT'}):
            raise ValueError('qualification date-state frame claims new timing semantics')
        reasons = frame.eligibility_reason
        if ((reasons == 'ELIGIBLE_VENDOR_RECONSTRUCTION') != frame.eligible).any() or (
                reasons.str.startswith('UNKNOWN_', na=False) != frame.eligibility_unknown).any():
            raise ValueError('qualification reasons disagree with states')

    def query_state(self, day):
        """Actual frozen date classification, independent of any selected output IDs."""
        frame = self.backend.query_at(day)
        self._validate_frame(frame,day)
        self._last_state = day, frame.copy(deep=True)
        return frame

    def for_node(self, node, *, consumer_asof=None, frame=None):
        key = node if isinstance(node,str) else node['key']
        trusted = self._nodes.get(key)
        if trusted is None or (not isinstance(node,str) and dict(node) != trusted):
            raise ValueError('qualification request differs from the trusted node plan')
        node = trusted
        if node['domain'] != XNAS_DOMAIN or not node['is_XNAS_roster']:
            raise ValueError('node needs its own native market evidence, not XNAS roster')
        asof = aware(node['asof_at'])
        known = aware(node['known_at_model']) if node['known_at_model'] is not None else None
        cutoff = min(asof,aware(consumer_asof)) if consumer_asof else asof
        day = node['date_key']
        if frame is not None:
            self._validate_frame(frame,day)
        if self._last_state is None or self._last_state[0] != day:
            self.query_state(day)
        proven = self._last_state[1]
        if frame is not None and not frame.equals(proven):
            raise ValueError('injected qualification frame differs from frozen engine date state')
        frame = proven
        reason = ('HELD_UNKNOWN_QUALIFICATION_CLOCK' if known is None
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

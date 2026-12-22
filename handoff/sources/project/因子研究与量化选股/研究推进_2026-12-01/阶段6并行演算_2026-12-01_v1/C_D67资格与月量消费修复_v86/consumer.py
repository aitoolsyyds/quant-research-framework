"""In-memory D66 node roster provider and explicit model-clock D67 volume adapter."""
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from types import MappingProxyType, SimpleNamespace
from zoneinfo import ZoneInfo

import numpy as np

HERE = Path(__file__).resolve().parent
STATE_CODES = {'EXCLUDED': 0, 'ELIGIBLE': 1, 'UNKNOWN': 2}
ORIGIN_SUFFIX = '_NATIVE_PREPARED_QUALIFICATION_ONLY'
VERSION = 'C86_D66_TRUSTED_NODE_ROSTER_AND_EXPLICIT_D67_MODEL_VOLUME_V1'


def _frozen(directory, filename, manifest_sha, module_name):
    root = HERE.parent / directory
    raw_manifest = (root/'delivery_manifest.json').read_bytes()
    if sha256(raw_manifest).hexdigest() != manifest_sha:
        raise ValueError('FROZEN_MANIFEST_MISMATCH: '+directory)
    member = json.loads(raw_manifest)['members'][filename]
    path = root/filename
    raw = path.read_bytes()
    if (len(raw),sha256(raw).hexdigest()) != (member['bytes'],member['sha256']):
        raise ValueError('FROZEN_CODE_MISMATCH: '+filename)
    spec = spec_from_file_location(module_name,path)
    module = module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        exec(compile(raw,str(path),'exec'),vars(module))
    except BaseException:
        sys.modules.pop(module_name,None)
        raise
    return module


d65 = _frozen('D_资格节点边界与压缩预算修复_v65','qualification.py',
    '846c5c8a9a5a92081f8668dfa7b19d8c624c1b0eab7cd67cab53af2226f5043b','_c86_frozen_qualification_d65')
d67 = _frozen('D_剩余39共享输入适配_v67','supply.py',
    '1d95439fd15be0005c92874fc79e3ff92b38a63865a24370e4920a6aab85c72e','_c86_frozen_supply_d67')


class RosterUnavailable(ValueError):
    state = 'HELD'

    def __init__(self, key, reason):
        self.node_key = key
        self.reason = reason
        super().__init__(f'{reason}: {key}')


@dataclass(frozen=True, kw_only=True)
class NodeRoster(d67.Roster):
    node_key: str
    policy: str
    observation: str
    asof_at: str
    actual_published_at: None = None
    actual_available_at: None = None


class PreparedRosterProvider:
    """Use caller-loaded D66 arrays and index. This class does not open files."""

    def __init__(self, axes, index, trusted_nodes, sessions, *, origin, roster_locator, index_locator):
        if (origin not in ('ARTIFICIAL','REAL') or index.get('origin') != origin + ORIGIN_SUFFIX
                or index.get('actual_published_at') is not None
                or index.get('actual_available_at') is not None
                or index.get('selected_targets_are_separate') is not True):
            raise ValueError('D66_ROSTER_ORIGIN_OR_ACTUAL_CLOCK')
        if not all(isinstance(locator,str) and locator for locator in (roster_locator,index_locator)):
            raise ValueError('D66_REQUIRED_SOURCE_LOCATORS')
        native = np.asarray(axes['native'])
        day = np.asarray(axes['date'])
        state = np.asarray(axes['state'])
        if (native.ndim != 1 or native.dtype.kind not in 'iu' or
                len(native) != index['exact_native_axis_count'] or day.ndim != 1 or day.dtype.kind != 'U'
                or state.shape != (len(day),len(native)) or state.dtype.kind not in 'iu'
                or index['state_codes'] != STATE_CODES or not np.isin(state,tuple(STATE_CODES.values())).all()):
            raise ValueError('D66_STATE_OR_NATIVE_AXIS')
        self.axis = tuple(int(n) for n in native)
        if not self.axis or min(self.axis) <= 0:
            raise ValueError('D66_INVALID_NATIVE_ID')
        dates = day.tolist()
        if dates != sorted(set(dates)) or any(date.fromisoformat(d).isoformat()!=d for d in dates):
            raise ValueError('D66_DATE_AXIS')

        sessions = tuple(sessions)
        session_dates = [row['session_date'] for row in sessions]
        closes = [d67.aware(row['close']) for row in sessions]
        ny = ZoneInfo('America/New_York')
        if (not session_dates or session_dates != sorted(set(session_dates))
                or any(c.astimezone(ny).date().isoformat()!=d for d,c in zip(session_dates,closes,strict=True))):
            raise ValueError('D66_BOUND_SESSION_AXIS')
        lines = np.asarray(axes.get('master_line',np.zeros(len(native),dtype=np.int32)))
        if lines.shape != native.shape or lines.dtype.kind not in 'iu':
            raise ValueError('D66_MASTER_LOCATOR_AXIS')
        # D65 validates the entire trusted plan. No query_at backend is installed.
        shape = SimpleNamespace(
            master=[dict(permaticker=n,_source_line=int(line)) for n,line in zip(self.axis, lines,strict=True)],
            session_dates=session_dates,calendar={'close':closes})
        bound = d65.Qualification(shape,origin=origin,source_pins={},trusted_nodes=trusted_nodes)
        self.nodes = MappingProxyType(dict(bound._nodes))
        self._rank_positions = {n:i for i,n in enumerate(self.axis)}
        self.origin = origin
        self.roster_locator = roster_locator
        self.index_locator = index_locator
        self._source_locator_pins = deepcopy(index.get('source_locator_pins',{}))
        self._positions = {d:i for i,d in enumerate(dates)}
        self._prepared_keys = set()
        self._state = state.copy()
        self._state.flags.writeable = False
        source_rows = index['dates']
        if [item['date'] for item in source_rows] != dates:
            raise ValueError('D66_DATE_INDEX_BINDING_MISMATCH')
        for i,item in enumerate(source_rows):
            row = self._state[i]
            counts = {label:int((row==code).sum()) for label,code in STATE_CODES.items()}
            reported = item['counts']
            if (set(reported)-STATE_CODES.keys() or any(type(v) is not int for v in reported.values())
                    or any(reported.get(name,0)!=count for name,count in counts.items())):
                raise ValueError('D66_STATE_COUNT_MISMATCH')
            for small in item['nodes']:
                key = small['key']
                node = self.nodes.get(key)
                if (key in self._prepared_keys or node is None or not node['is_XNAS_roster']
                        or node['date_key'] != item['date'] or node['policy'] != small['policy']
                        or node['known_at_model'] is None
                        or d67.aware(node['known_at_model']) != d67.aware(small['known_at'])):
                    raise ValueError('D66_INDEX_NODE_POLICY_DATE_OR_CLOCK_MISMATCH')
                self._prepared_keys.add(key)

        self._line_arrays = {'master_line':lines.copy()}
        for key in ('life_line','exchange_line','sic_line'):
            if key in axes:
                line_array = np.asarray(axes[key])
                if line_array.shape != state.shape or line_array.dtype.kind not in 'iu':
                    raise ValueError('D66_CANDIDATE_LOCATOR_AXIS')
                self._line_arrays[key] = line_array.copy()
        self._partition_cache = {}

    @property
    def source_locator_pins(self):
        return deepcopy(self._source_locator_pins)

    def as_pools(self):
        return d67.Pools(self.nodes,self,self.origin)

    def __call__(self, node):
        return self.for_node(node)

    def for_node(self, requested, *, consumer_asof=None):
        key = requested if isinstance(requested,str) else requested['key']
        node = self.nodes.get(key)
        if node is None or (not isinstance(requested,str) and dict(requested) != node):
            raise ValueError('D66_REQUEST_DIFFERS_FROM_TRUSTED_D65_NODE')
        if not node['is_XNAS_roster'] or node['domain'] != d65.XNAS_DOMAIN:
            raise ValueError('D66_NOT_AN_XNAS_ROSTER_NODE')
        if node['known_at_model'] is None:
            raise RosterUnavailable(key,'HELD_UNKNOWN_QUALIFICATION_CLOCK')
        known, asof = map(d67.aware,(node['known_at_model'],node['asof_at']))
        cutoff = min(asof,d67.aware(consumer_asof)) if consumer_asof is not None else asof
        if known > cutoff:
            raise RosterUnavailable(key,'HELD_FUTURE_QUALIFICATION_CLOCK')
        day = node['date_key']
        if day not in self._positions:
            raise RosterUnavailable(key,'HELD_ROSTER_DATE_NOT_PREPARED')
        if key not in self._prepared_keys:
            raise RosterUnavailable(key,'HELD_ROSTER_NODE_NOT_PREPARED')
        pos = self._positions[day]
        if pos not in self._partition_cache:
            row = self._state[pos]
            self._partition_cache[pos] = {
                label.lower():frozenset(self.axis[j] for j in np.flatnonzero(row==code))
                for label,code in STATE_CODES.items()
            }
        locator = f'{self.roster_locator}#state[{pos},:]|{self.index_locator}#{key}'
        return NodeRoster(day,self.origin,self.axis,model_at=node['known_at_model'],
            source_locator=locator,node_key=key,policy=node['policy'],
            observation=node['observation'],asof_at=node['asof_at'],**self._partition_cache[pos])

    def candidate_locator(self, requested, native_id, *, consumer_asof=None):
        roster = self.for_node(requested,consumer_asof=consumer_asof)
        if type(native_id) is not int or native_id not in self._rank_positions:
            raise ValueError('D66_CANDIDATE_NOT_ON_CANONICAL_AXIS')
        i,j = self._positions[roster.date_key], self._rank_positions[native_id]
        lines = {k:int(a[j] if k=='master_line' else a[i,j]) for k,a in self._line_arrays.items()}
        return {'native_security_id':native_id,'roster_locator':roster.source_locator,
                'array_date_index':i,'array_native_index':j,
                'source_lines':{k:v for k,v in lines.items() if v>0}}


@dataclass(frozen=True)
class _LegacyVolumeInput:
    date: date
    source_row_id: int
    volume: float | None
    field_issue_mask: int
    model_clock: datetime | None

    def __getitem__(self,key):
        # The original private kernel wire named its model-only clock available_at.
        return self.model_clock if key=='available_at' else getattr(self,key)


def strict_volume(rows, expected, *, full_coverage, cutoff, model_clock_field='assumed_available_at'):
    """Feed only a named modeled clock to the old D67 aggregation, preserving actual NULL."""
    actual = {'available_at','published_at','actual_available_at','actual_published_at'}
    if not isinstance(model_clock_field,str) or not model_clock_field or model_clock_field in actual:
        raise ValueError('VOLUME_REQUIRES_EXPLICIT_MODEL_CLOCK_FIELD')
    asof = d67.aware(cutoff)
    supplied = []
    for row in rows:
        if any(row.get(field) is not None for field in actual):
            raise ValueError('VOLUME_ACTUAL_PUBLICATION_OR_AVAILABILITY_MUST_STAY_NULL')
        stamp = row.get(model_clock_field)
        clock = d67.aware(stamp) if stamp is not None else None
        supplied.append(_LegacyVolumeInput(row['date'],row['source_row_id'],row['volume'],
                         row['field_issue_mask'],clock if clock is not None and clock<=asof else None))
    return d67.strict_volume(supplied,expected,full_coverage=full_coverage)

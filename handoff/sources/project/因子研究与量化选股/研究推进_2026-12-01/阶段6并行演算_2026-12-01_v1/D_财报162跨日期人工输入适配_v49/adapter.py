"""Artificial, supplied fiscal vintages to the accepted B36/D31/D32 numerical kernels."""
from bisect import bisect_right
from calendar import monthrange
from collections import defaultdict
from dataclasses import dataclass
from copy import deepcopy
from datetime import date
from fractions import Fraction
from pathlib import Path
from types import MappingProxyType
import hashlib
import importlib.util
import inspect
import json
import re
import sys
import textwrap

sys.dont_write_bytecode = True
HOME = Path(__file__).resolve().parent
BASE = HOME.parent
VERSION = 'D49_ARTIFICIAL_FISCAL162_ASOF_V1'
ACCOUNTING = {'ARY': 'ANNUAL_FLOW_AND_PERIOD_END_BALANCE',
              'ARQ': 'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'}
QUALITY = {'VALID', 'SOURCE_MISSING', 'CACHE_GAP', 'HELD_UNKNOWN',
           'REJECTED_QUALITY', 'REJECTED_NONRELIANCE'}
UNIT_FIELDS = {'normalized_unit': 'currency', 'consumer_scale_power10': 0,
               'currency_basis': 'NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED'}

def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module

B36 = _load('_d49_frozen_B36', BASE/'B_REAL财报162共享接入_v36/bridge.py')
D31 = B36.BASE
UNITS = json.loads((BASE/'B_财报162输出单位边界_v43/unit_mapping.json').read_bytes())['sources']
SOURCES = tuple(B36.SPECS)
FIELD_UNION = tuple(sorted({field for spec in B36.SPECS.values() for field in
                            (spec.get('source_entry') or {}).get('numeric_fields', ['assets'])}))
EFFECTIVE = {sid: tuple(B36.effective_fields(B36.SPECS[sid])) for sid in SOURCES}
assert set(SOURCES) == set(UNITS) and len(SOURCES) == 162

def _document_bytes(document):
    return json.dumps(document, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()

def digest(document):
    return hashlib.sha256(_document_bytes(document)).hexdigest()

def _freeze(x):
    if isinstance(x, dict):
        return MappingProxyType({k: _freeze(v) for k, v in x.items()})
    if isinstance(x, list):
        return tuple(_freeze(v) for v in x)
    return x

def _keys(obj, expected):
    if type(obj) is not dict or set(obj) != set(expected.split()):
        raise ValueError('EXACT_SUPPLIED_SCHEMA:'+expected)

def _day(s):
    if type(s) is not str or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', s):
        raise ValueError('ISO_CALENDAR_DAY_REQUIRED')
    return date.fromisoformat(s)

def _sid(s):
    return isinstance(s, str) and re.fullmatch(r'ARTIFICIAL:[A-Za-z0-9_-]+', s)

def _group_add(groups, key, item):
    groups[key].append(_freeze(item))

@dataclass(frozen=True, slots=True)
class Prepared:
    input_sha256: str
    identities: object
    units: object
    reports: object
    vintages: object
    notices: object
    sessions: tuple

def _prepare(document, expected_input_sha256):
    _keys(document, 'origin accounting identities field_units reports vintages notices sessions')
    if document['origin'] != 'ARTIFICIAL' or document['accounting'] != ACCOUNTING:
        raise ValueError('ARTIFICIAL_NATIVE_ARY_ARQ_ONLY')
    packet = _document_bytes(document)
    tag = hashlib.sha256(packet).hexdigest()
    if expected_input_sha256 is not None and tag != expected_input_sha256:
        raise ValueError('SUPPLIED_INPUT_DIGEST_MISMATCH')
    document = json.loads(packet)
    identities = document['identities']
    for sid, ident in identities.items():
        _keys(ident, 'issuer_id currency entity_scope complete_report_catalog')
        if (not _sid(sid) or not _sid(ident['issuer_id'])
            or not re.fullmatch(r'[A-Z]{3}', ident['currency'])
            or ident['entity_scope'] != 'NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE'
            or ident['complete_report_catalog'] is not True):
            raise ValueError('EXPLICIT_ARTIFICIAL_ENTITY_CURRENCY_COMPLETE_CATALOG')
    if set(document['field_units']) != set(FIELD_UNION):
        raise ValueError('EXACT_OPERATOR_FIELD_UNION')
    # Unit semantics are checked per requested role, so a wrong unused unit stays local.
    for unit in document['field_units'].values():
        _keys(unit, 'normalized_unit consumer_scale_power10 currency_basis')
    sessions = tuple((_day(d), D31.aware(t)) for d, t in document['sessions'])
    if not sessions or any(t.date() != d for d, t in sessions) or any(
        a[0] >= b[0] or a[1] >= b[1] for a, b in zip(sessions, sessions[1:])):
        raise ValueError('SORTED_UNIQUE_SESSION_CLOSE_AXIS')
    reports = defaultdict(list)
    catalog = {}
    months = set()
    for row in document['reports']:
        _keys(row, 'security_id dimension reportperiod fiscalperiod known_at locator')
        sid, dim, rp = row['security_id'], row['dimension'], row['reportperiod']
        day = _day(rp)
        regex = {'ARY': r'\d{4}-FY', 'ARQ': r'\d{4}-Q[1-4]'}.get(dim)
        key = sid, dim, rp
        month_key = sid, dim, day.year, day.month
        if (sid not in identities or not regex or not re.fullmatch(regex, row['fiscalperiod'])
            or not row['locator'] or D31.aware(row['known_at']).date() < day
            or key in catalog or month_key in months):
            raise ValueError('EXACT_NATIVE_REPORT_CATALOG')
        months.add(month_key)
        catalog[key] = row
        _group_add(reports, sid, row)
    for items in reports.values():
        items.sort(key=lambda row: (row['dimension'], row['reportperiod']))
    vintages, notices = defaultdict(list), defaultdict(list)
    locators = {}
    for row in document['vintages']:
        _keys(row, 'security_id issuer_id currency dimension reportperiod fiscalperiod field '
                   'filing_day available_at known_at quality value locator actual_published_at actual_available_at')
        key = row['security_id'], row['dimension'], row['reportperiod']
        report = catalog.get(key)
        if report is None or row['field'] not in FIELD_UNION:
            raise ValueError('FIELD_OR_REPORT_OUTSIDE_DECLARED_CATALOG')
        ident = identities[key[0]]
        if (row['issuer_id'] != ident['issuer_id'] or row['currency'] != ident['currency']
            or row['fiscalperiod'] != report['fiscalperiod']):
            raise ValueError('CROSS_ENTITY_CURRENCY_OR_PERIOD')
        if row['actual_published_at'] is not None or row['actual_available_at'] is not None:
            raise ValueError('ACTUAL_PUBLICATION_UNKNOWN_FOR_ARTIFICIAL_ROWS')
        filing = _day(row['filing_day'])
        known = D31.aware(row['known_at'])
        available = D31.aware(row['available_at']) if row['available_at'] is not None else None
        if (_day(key[2]) > filing or filing > known.date()
            or known < D31.aware(report['known_at'])
            or available is not None and (available.date() <= filing or available < known)
            or not row['locator'] or row['locator'] in locators):
            raise ValueError('INCONSISTENT_FILING_CLOCK_OR_LOCATOR')
        if row['quality'] not in QUALITY:
            raise ValueError('EXPLICIT_FIELD_QUALITY')
        if row['quality'] == 'VALID':
            D31.number(row['value'])
        elif row['value'] is not None:
            raise ValueError('NONVALID_FACT_MUST_BE_NULL')
        cell_key = key+(row['field'],)
        locators[row['locator']] = (cell_key, available, row['quality'])
        _group_add(vintages, cell_key, row)
    seen_notices = set()
    for row in document['notices']:
        _keys(row, 'security_id dimension reportperiod field available_at locator resolution_locator')
        key = row['security_id'], row['dimension'], row['reportperiod']
        cell_key = key+(row['field'],)
        if (key not in catalog or row['field'] not in FIELD_UNION or not row['locator']
            or row['locator'] in seen_notices or row['locator'] in locators):
            raise ValueError('EXPLICIT_NONRELIANCE_FIELD_SCOPE')
        seen_notices.add(row['locator'])
        at = D31.aware(row['available_at'])
        if at < D31.aware(catalog[key]['known_at']):
            raise ValueError('NOTICE_BEFORE_CATALOG_KNOWLEDGE')
        resolution_at = None
        if row['resolution_locator'] is not None:
            resolution = locators.get(row['resolution_locator'])
            if (not resolution or resolution[0] != cell_key or resolution[1] is None
                or resolution[1] <= at or resolution[2] != 'VALID'):
                raise ValueError('EXACT_LATER_CORRECTION_FOR_NOTICE')
            resolution_at = resolution[1].isoformat()
        _group_add(notices, cell_key, dict(row, resolution_at=resolution_at))
    def sealed(groups):
        return MappingProxyType({key: tuple(rows) for key, rows in groups.items()})
    return Prepared(tag, _freeze(identities), _freeze(document['field_units']), sealed(reports),
                    sealed(vintages), sealed(notices), sessions)

def _visible_cell(vintages, notices, signal):
    known = [r for r in vintages if D31.aware(r['known_at']) <= signal]
    visible = [r for r in known if r['available_at'] is not None
               and D31.aware(r['available_at']) <= signal]
    unclocked = [r for r in known if r['available_at'] is None]
    # Accepted Stage 5 rule orders ELIGIBLE rows by source filing day, not by arrival clock.
    latest_day = max((r['filing_day'] for r in visible), default=None)
    latest = sorted((r for r in visible if r['filing_day'] == latest_day), key=lambda r: r['locator'])
    active = sorted((n for n in notices if D31.aware(n['available_at']) <= signal and
                    (n['resolution_at'] is None or D31.aware(n['resolution_at']) > signal)),
                    key=lambda r: r['locator'])
    if not latest and not unclocked and not active:
        return None
    refs = tuple(latest+sorted(unclocked, key=lambda r: r['locator']))
    times = [D31.aware(r['available_at'] or r['known_at']) for r in refs]
    times += [D31.aware(n['available_at']) for n in active]
    value = None
    if active:
        state = 'REJECTED_NONRELIANCE'
    elif unclocked or len(latest) != 1:
        state = 'HELD_UNKNOWN'
    else:
        state = latest[0]['quality']
        value = latest[0]['value'] if state == 'VALID' else None
    filing = latest_day if len(latest) == 1 and not unclocked else None
    return MappingProxyType(dict(value=value, quality=state, filing_date=filing,
        knowledge_at=max(times).isoformat(), references=refs, notices=tuple(active),
        selection_reason='ACTIVE_FIELD_NOTICE' if active else 'UNCLOCKED_KNOWN_VINTAGE'
        if unclocked else 'AMBIGUOUS_LATEST_FILING' if len(latest) > 1 else 'LATEST_FILING'))

class Context(B36.SelectedFiscalContext):
    """Only the input selection, fields and time evidence differ from the frozen bridge."""
    def __init__(self, prepared, sid, signal):
        self.sid = sid
        self.origin = 'ARTIFICIAL'
        self.signal = signal
        self.fields = FIELD_UNION
        self.catalog = tuple(x for x in prepared.reports.get(sid, ())
                             if D31.aware(x['known_at']) <= signal)
        self.catalog_keys = {(x['dimension'], x['reportperiod']): x for x in self.catalog}
        self._prepared = prepared
        self._selected = {}
        self._cell_memo = {}
        self._models = {}
        self._days = tuple(x[0] for x in prepared.sessions)

    def select(self, fields):
        fields = tuple(sorted(fields))
        if fields not in self._selected:
            selected = {}
            for dim, rp in self.catalog_keys:
                cells = {}
                for field in fields:
                    key = self.sid, dim, rp, field
                    if key not in self._cell_memo:
                        self._cell_memo[key] = _visible_cell(
                            self._prepared.vintages.get(key, ()),
                            self._prepared.notices.get(key, ()), self.signal)
                    cells[field] = self._cell_memo[key]
                present = {f: cell for f, cell in cells.items() if cell is not None}
                selected[dim, rp] = MappingProxyType(dict(field_cells=MappingProxyType(present),
                    values=MappingProxyType({f: cell['value'] for f, cell in present.items()})))
            self._selected[fields] = MappingProxyType(selected)
        return self._selected[fields]

    def model(self, anchor, policy):
        key = anchor, policy
        if key not in self._models:
            year, mon = anchor//12, anchor%12+1
            day = 1 if policy == 'MONTH_START' else monthrange(year, mon)[1]
            index = bisect_right(self._days, date(year, mon, day))
            if index == len(self._days):
                raise ValueError('REQUIRED_MODEL_CLOCK_MISSING')
            self._models[key] = self._prepared.sessions[index][1].isoformat()
        return self._models[key]

    def cells(self, row, dim, rp, fields, *, anchor=None, policy='MONTH_START'):
        out = {}
        for field in fields:
            cell = row['field_cells'].get(field) if row else None
            ref = dict(source_ref=dict(namespace='ARTIFICIAL_D49_FIELD', input_origin=self.origin,
                locator=self.catalog_keys[dim, rp]['locator'], selected_filing_day=cell['filing_date'] if cell else None,
                selection_reason=cell['selection_reason'] if cell else 'UNPROVED_FIELD_CACHE_GAP',
                version_locators=[v['locator'] for v in cell['references']] if cell else [],
                notice_locators=[n['locator'] for n in cell['notices']] if cell else []),
                reportperiod=rp, dimension=dim, field=field,
                native_assumed_available_at=cell['knowledge_at'] if cell else None,
                model_anchor_next_session_close=self.model(anchor, policy) if anchor is not None else None)
            out[field] = dict(value=D31.number(cell['value']) if cell and cell['quality']=='VALID' else None,
                              state=cell['quality'] if cell else 'CACHE_GAP', refs=(ref,))
        return out

    def membership(self, dim, rp, anchor):
        report = self.catalog_keys[dim, rp]
        return [dict(source_ref=dict(namespace='ARTIFICIAL_D49_REPORT_CATALOG', locator=report['locator'],
            input_origin=self.origin), reportperiod=rp, dimension=dim, field=None,
            requested_field='ROW_MEMBERSHIP_ONLY', native_assumed_available_at=report['known_at'],
            model_anchor_next_session_close=self.model(anchor, 'MONTH_END'))]

# Reuse the complete D31 branch computation. Its selected-report membership proof
# previously borrowed the first numeric field's clock. Only that statement is replaced.
old_membership = ("row=selected[dim,rp];used=list(next(iter(raw[m].values()))['refs']);"
                  "used=[dict(x,model_anchor_next_session_close=self.model(m+4,'MONTH_END'),"
                  "requested_field='ROW_MEMBERSHIP_ONLY')for x in used]")
jkp_source = textwrap.dedent(inspect.getsource(D31.FiscalContext._jkp))
assert jkp_source.count(old_membership) == 1
jkp_source = jkp_source.replace(old_membership, 'used=self.membership(dim,rp,m+4)')
jkp_env = dict(D31.__dict__)
exec(compile(jkp_source, str(HOME/'adapter.py')+':D31_MEMBERSHIP_ONLY_ADAPTER', 'exec'), jkp_env)
Context._jkp = jkp_env['_jkp']

def _artificial_trace(value):
    # The B36 grid's two gap labels were named for its REAL producer.
    if isinstance(value, dict):
        for key, item in value.items():
            if key == 'namespace' and item in {'REAL_PREPARED_REPORT_GAP', 'REAL_PREPARED_FIELD_CARRY_GAP'}:
                value[key] = item.replace('REAL_PREPARED_', 'ARTIFICIAL_D49_', 1)
            else:
                _artificial_trace(item)
    elif isinstance(value, (tuple, list)):
        for item in value:
            _artificial_trace(item)

def calculate(document, requests, *, expected_input_sha256=None):
    """One input snapshot per call. No external index, prepared cache or result is accepted."""
    data = _prepare(document, expected_input_sha256)
    contexts = {}
    seen = set()
    out = []
    for q in requests:
        _keys(q, 'source_id security_id period_id signal_at')
        sid, name, period = q['security_id'], q['source_id'], q['period_id']
        key = name, sid, period
        if key in seen or name not in B36.SPECS or sid not in data.identities:
            raise ValueError('EXACT_UNIQUE_ARTIFICIAL_REQUEST_KEYS')
        seen.add(key)
        target = D31.target_month(period)
        signal = D31.aware(q['signal_at'])
        if signal.year*12+signal.month-1 < target:
            raise ValueError('FUTURE_TARGET_PERIOD')
        spec, unit = B36.SPECS[name], UNITS[name]
        if (spec['source_version'], spec['project_version']) != (unit['source_version'], unit['project_version']):
            raise ValueError('B43_UNIT_SOURCE_VERSION_DRIFT')
        if unit['raw_kind'] != 'rational_exact' or len(unit['components']) != 1:
            raise ValueError('EXPECTED_SINGLE_EXACT_FISCAL_COMPONENT')
        row = dict(source_id=name, security_id=sid, period_id=period,
            signal_available_at=signal.isoformat(), origin='ARTIFICIAL', context_version=VERSION,
            source_version=unit['source_version'], project_version=unit['project_version'],
            component_id=unit['components'][0], parameters=deepcopy(unit['parameters']),
            unit_basis=unit['output_unit'], raw_kind=unit['raw_kind'],
            native_reporting_currency=data.identities[sid]['currency'],
            actual_published_at=None, actual_available_at=None)
        if any(data.units[f] != UNIT_FIELDS or type(data.units[f]['consumer_scale_power10']) is not int
               for f in EFFECTIVE[name]):
            raw = dict(raw_exact=None, state='REJECTED', reason='FIELD_UNIT_OR_ROLE_MISMATCH',
                       latest_input_available_at=None, used=[], details={})
        else:
            context_key = sid, signal
            if context_key not in contexts:
                contexts[context_key] = Context(data, sid, signal)
            ctx = contexts[context_key]
            # D31's calculator is reused with per-request sparse declared-field selection.
            field_names = (spec.get('source_entry') or {}).get('numeric_fields', ['assets'])
            selected = ctx.select(field_names)
            mod, op = D31.components(spec)
            if spec['kind'] == 'finance':
                result = ctx._jkp(spec, mod, op, spec['source_entry'], selected, sid, target, signal)
            elif spec['kind'] == 'osap_finance':
                result = ctx._osap(spec, mod, op, spec['source_entry'], selected, sid, target)
            else:
                raw = ctx._asset(spec, op, selected, sid, period, target, q['signal_at'])
                result = None
            if result is not None:
                value, state, reason, refs, details = result
                clocks = [D31.aware(ref[k]) for ref in refs
                    for k in ('native_assumed_available_at','model_anchor_next_session_close') if ref.get(k)]
                if any(at > signal for at in clocks):
                    value, state, reason = None, 'HELD', 'REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL'
                raw = dict(raw_exact=str(Fraction(value)) if value is not None else None,
                    state=state, reason=reason, latest_input_available_at=max(clocks).isoformat() if clocks else None,
                    used=refs, details=details)
        for key_name in ('state', 'reason', 'latest_input_available_at', 'used', 'details'):
            row[key_name] = raw[key_name]
        value = Fraction(raw['raw_exact']) if raw['raw_exact'] is not None else None
        row['raw_value'] = value
        row['raw_exact'] = str(value) if value is not None else None
        row['raw_numerator'] = str(value.numerator) if value is not None else None
        row['raw_denominator'] = str(value.denominator) if value is not None else None
        _artificial_trace(row['used'])
        _artificial_trace(row['details'])
        out.append(row)
    return out, dict(origin='ARTIFICIAL', input_sha256=data.input_sha256, expected_keys=len(seen),
                     contexts=len(contexts), field_projection_memos=sum(len(c._selected) for c in contexts.values()),
                     selected_cell_memos=sum(len(c._cell_memo) for c in contexts.values()))

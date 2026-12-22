"""Supplied artificial scope for the accepted C38 and D39 kernels."""
from copy import deepcopy
from datetime import date
from pathlib import Path
from types import MappingProxyType
import hashlib
import importlib.util
import inspect
import json
import re
import sys

sys.dont_write_bytecode = True
H = Path(__file__).resolve().parent
BASE = H.parent
VERSION = 'D53_ARTIFICIAL_DYNAMIC34_AGEFAM2_ABSENCE_CLOCK_V1'
AGE = 'OSAP:2026.10:FirmAge'
FAM = 'OSAP:2026.10:FirmAgeMom'
MOMVOL = 'OSAP:2026.10:MomVol'
MOMREV = 'OSAP:2026.10:MomRev'

def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module

C38 = load('_d50_c38', BASE/'C_横截面时钟缓存修复_v38/component.py')
C = C38.frozen
A = load('_d50_d39', BASE/'D_原生月龄与尾部Beta三项共享上下文_v39/component.py')
clock = C.clock
UNITS = C.Context.leaf.__globals__['UNITS']
SOURCES = (*C.SPECS, AGE, FAM)

def encode(doc):
    return json.dumps(doc, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()

def digest(doc):
    return hashlib.sha256(encode(doc)).hexdigest()

def exact(obj, keys):
    if type(obj) is not dict or set(obj) != set(keys.split()):
        raise ValueError('EXACT_ARTIFICIAL_PACKET_FIELDS:'+keys)

def artificial(value):
    return isinstance(value, str) and value.startswith('ARTIFICIAL:')

def _ranked_with_null_evidence(access, label, t, fn, ranker=None):
    """C38 replays required clocks and HELD evidence. Replay node-known NULLs too."""
    ctx = access.ctx
    key = label, t
    nulls = access.__dict__.setdefault('_d50_known_nulls_by_rank', {})
    if key in access.ranks:
        result = C38.ranked_isolated(access, label, t, fn, ranker)
        ctx.known_nulls.update(nulls[key])
        return result
    prior = ctx.known_nulls
    ctx.known_nulls = set()
    try:
        result = C38.ranked_isolated(access, label, t, fn, ranker)
        if key in access.ranks:
            nulls[key] = frozenset(ctx.known_nulls)
        return result
    finally:
        prior.update(ctx.known_nulls)
        ctx.known_nulls = prior

# C38 itself loads an independent C36 class namespace. This affects that D50
# module instance only, with the underlying rank and clock algorithm unchanged.
C.Access.ranked = _ranked_with_null_evidence

class DynamicContext(C.Context):
    """The original validated context with node-owned qualification evidence."""
    def pool(self, t):
        if 0 <= t < len(self.cal):
            p = self.dto['pools'][t]
            self.refs['POOL', t] = dict(kind='REFERENCE_POOL', index=t,
                period_id=self.cal[t]['period_id'], known_at=p['known_at'],
                reference_locator=p['qualification_version'], expected_members=p['expected_members'],
                members=p['members'], unknown_candidates=p['unknown_candidates'])
        return super().pool(t)

    def row_evidence(self):
        return dict(rank_pools=[v for k,v in sorted(self.refs.items(), key=lambda x:repr(x[0]))
                                 if k[0]=='POOL'],
                    used_cells=[dict(security_id=v['security_id'], index=v['index'],
                        period_id=self.cal[v['index']]['period_id'], field=v['field'],
                        locator=v['locator'], available_at=v['available_at'],
                        state=v.get('state'), unit=v.get('unit'),
                        lower=v.get('lower'), upper=v.get('upper'))
                        for k,v in sorted(self.refs.items(), key=lambda x:repr(x[0])) if k[0]!='POOL'])

# Reuse the whole C38-patched calculator. Only change acquisition of a validated
# context, and expose its already accumulated input evidence at row emission.
original = inspect.getsource(C.calculate)
a = 'sid=validate_request(req);ctx=Context(context)'
b = "'reference_count':len(ctx.refs),"
assert original.count(a)==original.count(b)==1
executable = original.replace(a, 'sid=validate_request(req);ctx=context').replace(
    b, b+"'dependency_evidence':ctx.row_evidence(),")
env = dict(C.__dict__)
exec(compile(executable, str(H/'adapter.py')+':C38_SUPPLY_ONLY', 'exec'), env)
calculate_dynamic = env['calculate']

def prepare_census(rows, calendar, ids):
    """One causal prefix census. Explicit absence and unknown are different."""
    by_index = {}
    for row in rows:
        exact(row, 'security_id month state known_at locator age_row')
        key = row['security_id'], row['month']
        if key in by_index or key[0] not in ids or not artificial(row['locator']):
            raise ValueError('EXACT_UNIQUE_CENSUS_KEY')
        if row['state'] not in ('OBSERVED','CONFIRMED_NO_OBSERVATION','UNKNOWN'):
            raise ValueError('OBSERVATION_CENSUS_STATE')
        if row['known_at'] is not None:
            clock(row['known_at'])
        if (row['state']=='OBSERVED') != (row['age_row'] is not None):
            raise ValueError('OBSERVATION_STATE_AND_FACT_AGREE')
        if row['age_row'] is not None:
            fact = row['age_row']
            exact(fact, 'vendor_left_censored vendor_history_origin units nominal_price_quality_ready '
                        'last_observed_closeunadj monthly_price_index_return_last_observed '
                        'monthly_return_status endpoint_field_issue_mask assumed_available_at')
            if fact['assumed_available_at'] is not None:
                clock(fact['assumed_available_at'])
        by_index[key] = row
    if set(by_index) != {(p,c['period_id']) for p in ids for c in calendar}:
        raise ValueError('EXACT_CENSUS_GRID_WITH_EXPLICIT_UNKNOWN')
    derived = {}
    for sid in ids:
        low = high = 0
        first = None
        latest = None
        prefix_atoms = []
        origin_incomplete = False
        for c in calendar:
            period = c['period_id']
            atom = by_index[sid,period]
            at = clock(atom['known_at']) if atom['known_at'] else None
            ready = clock(c['input_ready_at'])
            if at is not None and at < clock(c['close_at']):
                raise ValueError('CENSUS_KNOWLEDGE_PRECEDES_MONTH_CLOSE')
            state = atom['state'] if at is not None and at <= ready else 'UNKNOWN'
            if state=='OBSERVED':
                low += 1
                high += 1
                if first is None:first = period
            elif state=='UNKNOWN':
                high += 1
            if at is not None and at <= ready:
                latest = max(at, latest) if latest else at
            visible = at is not None and at <= ready
            locator = atom['locator'] if visible else f'ARTIFICIAL:CENSUS_GAP:{sid}:{period}'
            prefix_atoms.append([period, locator, state, at.isoformat() if visible else None])
            fact = None
            if state=='OBSERVED':
                raw = atom['age_row']
                origin = date.fromisoformat(raw['vendor_history_origin'])
                left = raw['vendor_left_censored']
                if type(left) is not bool or (origin==date(1997,12,31)) != left:
                    raise ValueError('EXPLICIT_VENDOR_LEFT_CENSOR_EVIDENCE')
                # Exact native observed count requires a certified beginning. This
                # fixture supplies the full prefix from its first observed month.
                if first != origin.strftime('%Y%m'):
                    if origin.strftime('%Y%m') >= calendar[0]['period_id'] and high==low:
                        raise ValueError('VENDOR_ORIGIN_MUST_MATCH_COMPLETE_PREFIX')
                    origin_incomplete = True
                stamp = clock(raw['assumed_available_at']) if raw['assumed_available_at'] else None
                if stamp is not None and stamp < ready:
                    raise ValueError('ENDPOINT_FACT_CLOCK_PRECEDES_ROLE_READY')
                if high==low and not origin_incomplete:
                    effective = max(stamp, latest) if stamp is not None and latest is not None else stamp
                    fact = dict(raw, security_id=sid, month=period[:4]+'-'+period[4:], locator=atom['locator'],
                                vendor_observed_month_count=low,
                                assumed_available_at=effective.isoformat() if effective else None)
            derived[sid,period] = dict(lower=low, upper=None if origin_incomplete else high,
                available_at=max(latest,ready).isoformat() if latest else ready.isoformat(), locator=locator,
                observation_state=state, exact_complete=high==low and not origin_incomplete,
                prefix_ref=digest(prefix_atoms), fact=fact,
                absence_known_at=at.isoformat() if state=='CONFIRMED_NO_OBSERVATION' else None)
    return derived

def _dynamic(freq, raw, census=None):
    exact(raw,'ids calendar pools rows endpoints')
    for c in raw['calendar']:
        day = clock(c['close_at']).date()
        actual = day.isoformat() if freq=='daily' else day.strftime('%Y%m')
        if actual != c['period_id']:
            raise ValueError('CALENDAR_LABEL_CLOSE_MISMATCH')
    ids = set(raw['ids'])
    by_period = {c['period_id']:i for i,c in enumerate(raw['calendar'])}
    pools = []
    for i,p in enumerate(raw['pools']):
        exact(p, 'period_id expected_members members unknown_candidates known_at evidence_ref')
        if i>=len(raw['calendar']) or raw['calendar'][i]['period_id']!=p['period_id'] or not artificial(p['evidence_ref']):
            raise ValueError('POOL_MUST_BIND_OWN_PERIOD_AND_LOCATOR')
        if not set(p['unknown_candidates']) <= ids or len(p['unknown_candidates'])!=len(set(p['unknown_candidates'])):
            raise ValueError('EXACT_UNKNOWN_CANDIDATE_KEYS')
        pools.append(dict(expected_members=p['expected_members'], members=p['members'],
                          unknown_candidates=p['unknown_candidates'], known_at=p['known_at'],
                          qualification_version='ARTIFICIAL_'+p['evidence_ref']))
    schedules = []
    for e in raw['endpoints']:
        exact(e,'period_id signal_available_at eligible_output_ids eligibility_known_at')
        schedules.append(dict(period_id=e['period_id'], asof_index=by_period[e['period_id']],
            signal_available_at=e['signal_available_at'], output_ids=e['eligible_output_ids'],
            eligibility_known_at=e['eligibility_known_at']))
    rows = []
    for r in raw['rows']:
        exact(r,'security_id index fields')
        if freq=='monthly':
            if type(r['index']) is not int or not 0<=r['index']<len(raw['calendar']):
                raise ValueError('EXACT_NONNEGATIVE_CALENDAR_INDEX')
            period=raw['calendar'][r['index']]['period_id']
            count=census[r['security_id'],period]
            if count['observation_state']=='CONFIRMED_NO_OBSERVATION' and any(
                    cell['state']=='VALID' for cell in r['fields'].values()):
                raise ValueError('PREPARED_PRICE_CONTRADICTS_CONFIRMED_NO_OBSERVATION')
            r=dict(r, observation_count={k:count[k] for k in ('lower','upper','available_at','locator')})
        rows.append(r)
    if freq=='monthly':
        explicit = {(r['security_id'],r['index']) for r in rows}
        for sid in raw['ids']:
            for period,t in by_period.items():
                if (sid,t) not in explicit:
                    count=census[sid,period]
                    rows.append(dict(security_id=sid,index=t,fields={},
                        observation_count={k:count[k] for k in ('lower','upper','available_at','locator')}))
    return DynamicContext(dict(origin='ARTIFICIAL', frequency=freq, calendar_id='ARTIFICIAL_D50_'+freq,
        snapshot_id='ARTIFICIAL_D50_SUBMITTED_PACKET', ids=raw['ids'], calendar=raw['calendar'],
        pools=pools, rows=rows, schedules=schedules))

def _age_rows(source, period, out, monthly, census):
    schedule = monthly.schedules[period]
    t = schedule['asof_index']
    pool = monthly.dto['pools'][t]
    month = period[:4]+'-'+period[4:]
    members = pool['expected_members']
    if not set(out) <= set(members):
        raise ValueError('AGE_OUTPUT_REQUIRES_DECLARED_QUALIFICATION')
    complete = (set(members)==set(pool['members']) and not pool['unknown_candidates']
                and clock(pool['known_at']) <= clock(monthly.cal[t]['input_ready_at']))
    month_keys = [x['period_id'] for x in monthly.cal[max(0,t-5):t+1]]
    rows = []
    for sid in members:
        for mp in month_keys:
            fact = census[sid,mp]['fact']
            if fact is not None:rows.append(fact)
    dto = dict(origin='ARTIFICIAL', synthetic=True, version=A.VERSION, namespace=monthly.ids,
        monthly=rows, daily=[], references=[],
        monthly_history_complete={sid:census[sid,period]['exact_complete'] for sid in members},
        schedules=[dict(month=month,signal_available_at=schedule['signal_available_at'],
            pool=dict(members=members, known_at=pool['known_at'],complete=complete),
            output_members=out)])
    result = A.calculate(A.request(source), dto)
    for raw, diag in zip(result['rows'],result['diagnostics'],strict=True):
        sid = raw['security_id']
        raw['input_calendar_frequency']='monthly'
        raw['component_id']='value'
        raw['unit_basis']='OBSERVED_MONTH_COUNT' if source==AGE else 'SIMPLE_PRICE_INDEX_MOMENTUM'
        raw['origin']='ARTIFICIAL'
        raw['state']=raw['value_status']
        raw['source_version']=raw['original_definition_version']
        raw['project_version']=raw['project_definition_version']
        raw['scope_version']=VERSION
        raw['raw_kind']='integer' if source==AGE else 'float64'
        observation = census[sid,period]
        if raw['reason']=='NO_OBSERVED_TARGET_MONTH':
            # This NULL depends on the target absence, not on the history-count clock.
            raw['latest_input_available_at'] = max(
                clock(raw['latest_input_available_at']),
                clock(schedule['eligibility_known_at']),
                clock(observation['absence_known_at']),
            ).isoformat()
            raw['input_locators'].append(observation['locator'])
        raw['dependency_evidence']=dict(output_qualification=dict(period_id=period,
           known_at=pool['known_at'], locator=pool['qualification_version']),
           rank_pool=dict(period_id=period, expected_members=members,
           members=pool['members'], unknown_candidates=pool['unknown_candidates'], known_at=pool['known_at'],
           locator=pool['qualification_version']) if source==FAM or not complete else None,
           observation_count={k:v for k,v in observation.items() if k not in {'fact','absence_known_at'}},
           native_detail=diag['detail'])
        raw.pop('direction')
    return result['rows']

def calculate(document, requests, *, expected_input_sha256=None):
    exact(document,'origin daily monthly observation_census')
    if document['origin']!='ARTIFICIAL':
        raise ValueError('ARTIFICIAL_ORIGIN_REQUIRED')
    buffer = encode(document)
    snapshot = hashlib.sha256(buffer).hexdigest()
    if expected_input_sha256 is not None and snapshot!=expected_input_sha256:
        raise ValueError('SUPPLIED_INPUT_HASH_MISMATCH')
    # Detached snapshot, no caller-supplied prepared/derived objects or persisted results.
    doc = json.loads(buffer)
    for sid in doc['monthly']['ids']:A.synthetic_id(sid)
    counts = prepare_census(doc['observation_census'], doc['monthly']['calendar'], doc['monthly']['ids'])
    contexts = MappingProxyType({f:_dynamic(f,doc[f],counts if f=='monthly' else None)
                                 for f in ('daily','monthly')})
    out = []
    seen = set()
    for q in requests:
        exact(q,'source_id period_id security_ids')
        source, period, ids = q['source_id'], q['period_id'], q['security_ids']
        if source not in SOURCES or type(ids) is not list or not ids or len(set(ids))!=len(ids):
            raise ValueError('EXACT_SOURCE_AND_OUTPUT_SET')
        freq = 'daily' if source.startswith('FORMULAIC101:') else 'monthly'
        ctx = contexts[freq]
        schedule = ctx.schedules.get(period)
        if schedule is None or not set(ids)<=set(schedule['output_ids']):
            raise ValueError('EXACT_PERIOD_AND_ELIGIBLE_OUTPUT_IDS')
        keys = {(source,period,sid) for sid in ids}
        if keys&seen:
            raise ValueError('DUPLICATE_OUTPUT_KEY')
        seen |= keys
        if source in {AGE,FAM}:
            rows = _age_rows(source,period,ids,ctx,counts)
        else:
            ctx.schedules[period] = dict(schedule,output_ids=ids)
            try:
                req=C38.request(source)
                rows=calculate_dynamic(req,ctx,[period])['rows']
            finally:
                ctx.schedules[period]=schedule
            for row in rows:
                row['component_id']='raw'
                row['raw_value']=row.pop('raw')
                row['state']={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[row['status']]
                row['raw_kind']='float64'
                row['unit_basis']='BOUND_SOURCE_COMPONENT_UNITS'
                row['input_basis']=deepcopy(req['input_basis'])
                row['parameters']=deepcopy(req['parameters'])
                row['actual_published_at']=None
                row['actual_available_at']=None
                row['scope_version']=VERSION
                row.pop('score')
        if {(x['source_id'],x['period_id'],x['security_id']) for x in rows}!=keys or len(rows)!=len(keys):
            raise ValueError('EXACT_EXPECTED_KEYS_NO_OMISSION')
        out.extend(rows)
    return out, dict(origin='ARTIFICIAL',input_sha256=snapshot,
        prepared_census_keys=len(counts), complete_unique_output_keys=len(seen))

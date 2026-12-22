"""D74 native prefix and C140 columnar output for an adopted PRICE265 bucket-year."""
import argparse
from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
from types import FunctionType

from mask_plan import ADOPTION_SHA, HERE, wire


OLD = HERE.parent / 'price_production_real'
ANNUAL_SHA = '717bc60491a244becea179d873348dd565c9f2a5fc3623ec419a07b296c2d1f1'
C131_SHA = 'bf72ffa30d27d2c084d4e23297a635efd56fc1472c31f80af2f28b80effcf187'
REFERENCE = 'C125_DAILY_B57_FIXED_SEEDS_REFERENCE_V1'
REAL_PROFILE = 'PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'
STC_PROFILE = 'PRICE_STC_RATIONAL_UNITY_256_NATIVE_START_NO_RESET_V1_CANDIDATE'
STAGE = 'calculation_correctness_only'
REAL_BOUNDARY = 'D74_VERIFIED_ORDINARY_ARCHIVE_PREFIX'
SYNTH_BOUNDARY = 'ARTIFICIAL_D74_SHAPED_ARCHIVE_PREFIX'
KEY = ('period_id', 'security_id', 'source_id', 'component_id')


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def digest(value):
    return sha256(wire(value)).hexdigest()


def frozen_base():
    path = OLD / 'annual.py'
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == ANNUAL_SHA, 'FROZEN_ANNUAL_ADAPTER')
    # Loading is confined to the validated module namespace and does not call its CLI.
    import types
    mod = types.ModuleType('_adopted_annual_helpers')
    mod.__file__ = str(path)
    exec(compile(raw, str(path), 'exec'), vars(mod))
    return mod


@dataclass(frozen=True)
class D74Boundary:
    origin: str
    native_id: int
    namespace: int
    coverage_start: str
    coverage_end: str
    status: str
    reference: str
    input_complete_sha256: str
    native_index_sha256: str
    qualification_target_sha256: str
    verified_frame_set_sha256: str
    earliest_observed_date: str | None


def anchor(api, boundary, calendar, observed, provenance):
    require(type(boundary) is D74Boundary and boundary.namespace == 1 and
            type(boundary.native_id) is int and boundary.native_id > 0 and
            boundary.origin == api.origin == provenance['origin'], 'D74_ORIGIN_OR_NAMESPACE')
    real = boundary.origin == 'REAL'
    require((real and boundary.status == REAL_BOUNDARY and boundary.coverage_start == '1997-12-31')
            or (boundary.origin == 'ARTIFICIAL_NATIVE_SHAPE' and boundary.status == SYNTH_BOUNDARY),
            'D74_ARCHIVE_BOUNDARY_KIND')
    require(all(re.fullmatch(r'[a-f0-9]{64}', h) for h in (
        boundary.input_complete_sha256, boundary.native_index_sha256,
        boundary.qualification_target_sha256, boundary.verified_frame_set_sha256))
        and boundary.reference == f'{boundary.status}:{boundary.input_complete_sha256}:{boundary.native_id}',
        'D74_BOUNDARY_PINS')
    clock = datetime.fromisoformat
    days = [row['date'] for row in calendar]
    require(days and days == sorted(set(days))
            and (days[0], days[-1]) == (boundary.coverage_start, boundary.coverage_end)
            and all(date.fromisoformat(day).isoformat() == day for day in days)
            and all(clock(row['close_at']).utcoffset() is not None
                    and clock(row['ready_at']).utcoffset() is not None
                    and clock(row['close_at']) < clock(row['ready_at']) for row in calendar)
            and all(clock(a['ready_at']) == clock(b['close_at']) for a, b in zip(calendar, calendar[1:])),
            'D74_CONTIGUOUS_EXCHANGE_CALENDAR')
    day_set = set(days)
    require(all(type(k) is date and str(k) in day_set for k in observed), 'D74_FRAME_DAY_DOMAIN')
    earliest = str(min(observed)) if observed else None
    require(earliest == boundary.earliest_observed_date, 'D74_START_NOT_PROVEN_BY_CLOSED_FRAMES')
    return earliest


def recursive_dispatch(base):
    path = base.NUM / 'C_技术77原生起点出处绑定修复_v131/adapter.py'
    member = base.pin(path)
    require(member['sha256'] == C131_SHA, 'EXACT_NATIVE_START_KERNEL')
    original = base.module(member, '_d74_pinned_c131').run
    # C131 owns numerical dispatch. Give a private function instance the D74
    # verifier instead of changing its process-wide globals or inventing C127 pins.
    run = FunctionType(original.__code__, dict(original.__globals__, boundary_anchor=anchor),
                       original.__name__, original.__defaults__, original.__closure__)
    run.__kwdefaults__ = original.__kwdefaults__
    return run


def frame_boundary(req, frames, nplan, native, days, calendar, origin):
    end = days[-1]
    indexed = nplan['observations'].get(str(native))
    require(indexed is not None or native in nplan['natives_without_observations'],
            'UNCLASSIFIED_NATIVE_PREFIX')
    require(indexed is None or native not in nplan['natives_without_observations'],
            'CONTRADICTORY_NATIVE_CENSUS')
    windows = [row for row in (indexed['windows'] if indexed else []) if row['day_start'] <= end]
    pointers = {(row['path'], row['cache_row_group']) for row in windows}
    require(len(pointers) == len(windows), 'DUPLICATE_FRAME_POINTER')
    before = frames.used.copy()
    raw = frames.native(native, end)
    require(frames.used - before == pointers and
            all(r['source_namespace_id'] == 1 and r['published_at'] is None and r['available_at'] is None
                for r in raw), 'D74_FRAME_SET_NAMESPACE_AND_UNKNOWN_ACTUAL_CLOCK')
    first = min((w['day_start'] for w in windows), default=None)
    require(first == (str(raw[0]['date']) if raw else None), 'D74_FRAME_FIRST_ROW_WITNESS')
    status = REAL_BOUNDARY if origin == 'REAL' else SYNTH_BOUNDARY
    complete = req['input_complete']['sha256']
    proof = D74Boundary(origin, native, 1, calendar[0]['date'], end, status,
                       f'{status}:{complete}:{native}', complete, req['native_index']['sha256'],
                       req['target_sha256'], digest(windows), first)
    return raw, proof, windows


def clip(boundary, calendar, observed, opening, windows, end):
    from dataclasses import replace
    last = date.fromisoformat(end)
    slots = [s for s in calendar if s['date'] <= end]
    visible = {d: row for d, row in observed.items() if d <= last}
    opens = {k: row for k, row in opening.items() if k[1] <= last}
    first = boundary.earliest_observed_date
    view = replace(boundary, coverage_end=end,
                   verified_frame_set_sha256=digest([w for w in windows if w['day_start'] <= end]),
                   earliest_observed_date=first if first and first <= end else None)
    return view, slots, visible, opens


def calculate(req, out, *, appointments, targets):
    base = frozen_base()
    batch, codec, runtime, frame = base.runtime(req)
    core, plan, api, bridge, _, sources = runtime
    finite = [s for s in sources if s not in api.engine.seeds]
    recursive = [s for s in sources if s in api.engine.seeds]
    require(len(finite) == 188 and len(recursive) == 77 and req['stc_profile'] == STC_PROFILE,
            'ADOPTED_SOURCE_AND_STC_PROFILE')
    spec = {(r['source_id'], c) for r in plan['sources'] for c in r['components']}
    require(len(spec)==316 and sum(s in recursive for s, _ in spec)==107, 'EXACT_COMPONENT_CARDINALITY')
    nplan = base.obj(req['native_index'])
    require(nplan['blocking_input_issues'] is False and not nplan['native_coverage_unresolved']
            and not nplan['duplicate_native_date_rows'], 'D74_PREFIX_GEOMETRY_CLOSED')
    cal = (base.obj(req['calendar'])['calendar'] if req['mode'] == 'synthetic'
           else core.as_sessions(base.consume(req['calendar'], 2 << 20)))
    beginning, closing = nplan['accepted_range']
    cal = [r for r in cal if beginning <= r['date'] <= closing]
    app = {r['observation_session']: r for r in appointments}
    clock = {r['date']: r['ready_at'] for r in cal}
    require(all(r['qualification_asof_at'] == r['quote_ready_at'] == clock[d]
                and core.ss(r['score_at']) == core.ss(clock[d]) + timedelta(seconds=1)
                for d, r in app.items()), 'EXACT_C136_CLOCK')
    require(targets and digest({str(k): v for k, v in targets.items()}) == req['target_sha256']
            and all(days == sorted(set(days)) and days and set(days) <= app.keys() for days in targets.values()),
            'EXACT_DAILY_OUTPUT_TARGET_MASK')
    provenance = dict(origin=api.origin, snapshot=req['snapshot'],
        calendar_id=api.origin_prefix+'CAL_'+req['calendar']['sha256'],
        open_projection_sha=req['native_index']['sha256'], base_supply_sha=req['input_manifest_sha256'])
    recalc = recursive_dispatch(base)
    counts = Counter()
    pins = []
    attempted = []
    returned = []
    out.mkdir()
    try:
        def guard(_=None):
            require(core.peak_rss() <= req['rss_cap'] and core.footprint(out) <= req['output_cap']
                    and shutil.disk_usage(out).free >= req['disk_reserve'], 'OUTPUT_RSS_OR_FREE_SPACE_CAP')
        guard()
        with ExitStack() as stack:
            frames = base.Frames(dict(req, parts=[]), nplan, stack, frame, req['arrow_cap'])
            require(sum(p['bytes'] for p in req['parts']) <= req['prepared_encoded_cap']
                    and len({p['path'] for p in req['parts']}) == len(req['parts']),
                    'EXACT_ONCE_PREPARED_CONTAINER_SET')
            with (out/'prepared_io.jsonl').open('xb') as ledger:
                for part in req['parts']:
                    attempted.append(part)
                    ledger.write(core.wire(dict(event='BEFORE_OPEN', member=part))+b'\n')
                    ledger.flush()
                    member = base.Frames(dict(req, parts=[part]), nplan, stack, frame, req['arrow_cap'])
                    frames.readers.update(member.readers)
                    frames.reads.extend(member.reads)
                    returned.append(part)
                    ledger.write(core.wire(dict(event='VERIFIED_BUFFER_AND_FOOTER', member=part))+b'\n')
                    ledger.flush()
            for native, days in sorted(targets.items()):
                last = days[-1]
                calendar = [r for r in cal if r['date'] <= last]
                raw, boundary, windows = frame_boundary(req, frames, nplan, native, days, calendar, api.origin)
                obs, opening = bridge.cache_rows(raw, native, (calendar[0]['date'], last), api, origin=api.origin)
                prepared = api.prepare(native, calendar, obs, opening, provenance=provenance)
                atoms = [x['locator'] for row in prepared.context.rows.values() for x in row['fields'].values()]
                del prepared, raw
                table = codec.window({f'SHARADAR:{native}': atoms})
                locators = codec.Window(table)
                folder = out / str(native)
                folder.mkdir()
                win = codec.write_parquet(folder / 'window.parquet', table)
                pins.append(win)
                del table, atoms
                for offset in range(0, len(days), req['endpoint_block']):
                    block = days[offset:offset+req['endpoint_block']]
                    _, slots, visible, opens = clip(boundary, calendar, obs, opening, windows, block[-1])
                    prefix = batch.NativePrefix(runtime, native, slots, visible, opens, provenance)
                    rows = prefix.rows(appointments, block, finite)
                    for day in block:
                        view, slots, visible, opens = clip(boundary, calendar, obs, opening, windows, day)
                        rows.extend(recalc(api, view, slots, visible, opens, provenance,
                                           [app[day]], recursive, stc_profile=STC_PROFILE))
                    core.validate_rows(rows, plan, {})
                    rows.sort(key=lambda r: tuple(r[k] for k in KEY))
                    keys = {(r['period_id'], r['source_id'], r['component_id']) for r in rows}
                    require(keys == {(day, sid, c) for day in block for sid,c in spec} and
                            len(keys) == len(rows)
                            and all(r['security_id']==f'SHARADAR:{native}' and r['origin']==api.origin
                                    and r['signal_available_at']==app[r['period_id']]['score_at'] for r in rows),
                            'EXACT_BLOCK_316_KEYS_OR_ORIGIN')
                    counts.update(r['status'] for r in rows)
                    commit_dir = folder / f'block_{offset:03}'
                    cap = req['output_cap'] - core.footprint(out)
                    require(cap > 0, 'NO_REMAINING_OUTPUT_CAP')
                    codec.publish_year(commit_dir, req['year'], rows, win, req['input_manifest_sha256'],
                                       cap, locators=locators, observe=guard)
                    pins.append(core.pin(commit_dir / 'COMMIT.json'))
                    del rows, keys, prefix, visible, opens
                guard()
            reads = frames.reads
            groups = len(frames.used)
        expected = 316 * sum(map(len, targets.values()))
        require(sum(counts.values()) == expected, 'COMPLETE_BUCKET_YEAR')
        result = dict(scope=req['mode'], year=req['year'], bucket=req['bucket'], expected=expected,
                 observed=counts, files=pins, prepared_once=reads, selected_row_groups=groups,
                 target_sha256=req['target_sha256'], input_manifest_sha256=req['input_manifest_sha256'],
                 finite_source_count=188, recursive_source_count=77, production_profile=REAL_PROFILE,
                 stc_profile=STC_PROFILE, legacy_reference_only=REFERENCE, peak_rss=core.peak_rss(),
                 effects=False)
        ready = core.wire(result)
        require(core.footprint(out)+len(ready) <= req['output_cap'] and
                shutil.disk_usage(out).free >= req['disk_reserve']+len(ready), 'READY_OUTPUT_BUDGET')
        core.put(out/'READY.json', ready)
        return result
    except BaseException as error:
        core.put(out/'FAILURE.json', core.wire(dict(error=repr(error), committed_pins=pins,
                                                   attempted_parts=attempted, verified_parts=returned,
                                                   reported_ready=False, effects=False)))
        raise

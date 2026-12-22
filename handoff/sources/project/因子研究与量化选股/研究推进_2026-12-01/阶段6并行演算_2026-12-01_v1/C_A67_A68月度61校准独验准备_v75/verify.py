"""C75 control-only independent qualification, clocks and expected key recovery."""
from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from zoneinfo import ZoneInfo
import json
import os
import resource
import sys
import time
import traceback

import exchange_calendars as xc
import numpy as np

from fixtures import regressions

HERE = Path(__file__).resolve().parent
N = HERE.parent
A66 = N / 'A_正式月度61网格与列式原型_v66'
A67 = N / 'A_正式月度61精确预热物理计划_v67'
MANIFESTS = {
    A66: ('ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28', 'files'),
    A67: ('96323369a13623775e2987fdd5d26268bbbdbd98a1c463ee12554e072c2dcf92', 'members'),
}
DENSE_PERIODS = ('201001', '201912', '202001', '202012', '202512')
OVERLAY = (641563, 641950)
NY = ZoneInfo('America/New_York')
COUNTS = Counter()
READS = []


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def read(path, pin):
    st = path.stat()
    h = pin if type(pin) is str else pin['sha256']
    size = st.st_size if type(pin) is str else pin['bytes']
    assert path.parent in MANIFESTS and size == st.st_size
    assert not any(r['path'] == str(path) for r in READS)
    assert size + sum(r['bytes'] for r in READS) <= 32 << 20
    data = path.read_bytes()
    actual = digest(data)
    READS.append(dict(path=str(path), bytes=len(data), sha256=actual, role='frozen_control_or_qualification_axis'))
    assert actual == h and len(data) == size and path.stat().st_mtime_ns == st.st_mtime_ns
    return data


def write(name, obj):
    path = HERE / name
    b = canonical(obj) + b'\n'
    assert len(b) + sum(p.stat().st_size for p in HERE.iterdir() if p.is_file()) < 16 << 20
    with path.open('xb') as out:
        out.write(b)
    return dict(path=str(path), bytes=len(b), sha256=digest(b))


def aware(s):
    t = datetime.fromisoformat(s)
    assert t.utcoffset() is not None
    return t.astimezone(timezone.utc)


def check():
    manifest = {}
    for folder, (pin, field) in MANIFESTS.items():
        bound = json.loads(read(folder/'delivery_manifest.json', pin))[field]
        manifest[folder] = {r['relative_path']: r for r in bound}
        assert len(manifest[folder]) == len(bound)

    def get(root, file):
        return read(root/file, manifest[root][file])

    grid = json.loads(get(A66, 'qualification_grid.json'))
    shared = json.loads(get(A66, 'full_shared_warmup_readset.json'))
    physical = json.loads(get(A67, 'exact_quote_readset.json'))
    cal = json.loads(get(A67, 'calibration_scope_and_execution.json'))
    profile = json.loads(get(A67, 'qualification_scoring_clock_profile.json'))
    overlay = json.loads(get(A67, 'overlay_deferred_input_scope.json'))
    v4_leaf_code = get(A66, 'compact_physical_atoms.py')
    v4_axis_code = get(A66, 'sort_atom_axis.py')
    fixtures = regressions(v4_leaf_code, v4_axis_code)
    COUNTS['artificial_regressions'] = len(fixtures)
    full_axis_caps = {r['native_id']: r['last_requested_session']
                      for r in map(json.loads, get(A66, 'native_last_warmup_date.jsonl').splitlines())}
    periods = [f'{y}{m:02}' for y in range(2010, 2026) for m in range(1, 13)]
    eligible = {}
    unknown = {}
    with np.load(BytesIO(get(A66, 'eligibility_axes.npz')), allow_pickle=False) as axis:
        ids = axis['ids'].tolist()
        assert len(ids) == 21052 and ids == sorted(set(ids)) and all(type(x) is int and x > 0 for x in ids)
        assert axis['periods'].tolist() == periods
        for field, out in (('next_session_eligible', eligible), ('next_session_unknown', unknown)):
            packed = axis[field]
            assert packed.dtype == np.uint8 and packed.shape == (192, (len(ids)+7)//8)
            # Scalar bit decoding differs from A67's NumPy selector.
            for period, bits in zip(periods, packed):
                data = int.from_bytes(bits.tobytes(), 'little')
                members = set()
                while data:
                    mark = data & -data
                    j = mark.bit_length() - 1
                    assert j < len(ids)
                    members.add(ids[j])
                    data ^= mark
                out[period] = members
    loads = Counter(n % 64 for group in eligible.values() for n in group)
    assert sum(loads.values()) == 489677 and len(set().union(*eligible.values())) == 6075 and len(loads) == 64
    selected = max(loads, key=lambda k:(loads[k], -k))
    assert (selected, loads[selected]) == (8, 9140) == (cal['selected_bucket'], cal['selected_bucket_density_security_months'])
    counts = {r['period']: r for r in grid['periods']}
    announced = {r['period_id']: r for r in profile['periods']}
    assert set(counts) == set(announced) == set(periods)
    canonical_calendar = xc.get_calendar('XNAS', start='2009-12-01', end='2026-02-01')
    clocks = {}
    for p in periods:
        y, m = int(p[:4]), int(p[4:])
        last = date(y, m, monthrange(y, m)[1])
        last_session = canonical_calendar.date_to_session(last.isoformat(), direction='previous')
        following_session = canonical_calendar.next_session(last_session)
        end = last_session.date().isoformat()
        close = canonical_calendar.session_close(following_session).to_pydatetime()
        model = close + timedelta(seconds=1)
        p66, p67 = counts[p], announced[p]
        assert p66['month_end_observation'] == p67['observation_endpoint'] == end
        assert aware(p66['B53_like_score_at']) == aware(p67['B53_score_close_candidate']) == close
        assert aware(p66['stored_delayed_key_clock']) == aware(p67['original_qualification_model_clock']) == model
        assert aware(p67['proposed_minimum_score_clock']) == model
        assert model.astimezone(NY).date().isoformat() == p66['next_session_decision_date'] == p67['qualification_effective_date_NY']
        assert p67['actual_qualification_published_at'] is None and not p67['strict_known_at_proven']
        assert p67['eligible_security_months'] == p66['next_session']['eligible'] == len(eligible[p])
        assert p66['next_session']['unknown'] == len(unknown[p]) and not eligible[p] & unknown[p]
        clocks[p] = dict(period_id=p, observation_end=end, b53_close=close.isoformat(),
                         qualification_at=model.isoformat(), score_at=model.isoformat(),
                         actual_qualification_published_at=None, conditional_historical=True)

    assert not grid['strict_PIT'] and grid['actual_source_publication'] is None
    dense = {p: sorted(n for n in eligible[p] if n % 64 == selected) for p in DENSE_PERIODS}
    assert [len(dense[p]) for p in DENSE_PERIODS] == [51, 45, 45, 47, 41]
    transitions = {n: [p for p in periods if n in eligible[p]] for n in OVERLAY}
    assert [len(transitions[n]) for n in OVERLAY] == [20,18]
    by_native = defaultdict(list)
    dense_pairs = {(p,n) for p, group in dense.items() for n in group}
    overlay_pairs = {(p,n) for n, group in transitions.items() for p in group}
    assert len(dense_pairs) == 229 and len(overlay_pairs) == 38 and not dense_pairs & overlay_pairs
    for p,n in sorted(dense_pairs | overlay_pairs):
        by_native[n].append(p)
    by_separation_start = {r['permaticker']: r['ordinary_observation_start']
                           for r in overlay['historical_separation_mapping']}
    assert set(by_separation_start) == set(OVERLAY)
    assert all(clocks[p]['observation_end'] >= by_separation_start[n] for p,n in overlay_pairs)
    for declared, actual in ((cal['dense_endpoints'],dense_pairs),(cal['overlay_endpoints'],overlay_pairs)):
        assert {(r['period_id'],n) for r in declared for n in r['native_ids']} == actual
        assert sum(len(r['native_ids']) for r in declared) == len(actual)
        for r in declared:
            clock = clocks[r['period_id']]
            assert aware(r['scoring_model_clock']) == aware(clock['score_at']) and r['data_input_endpoint'] == clock['observation_end']
    native_caps = {}
    for n, pp in by_native.items():
        full = max(clocks[p]['observation_end'] for p in periods if n in eligible[p])
        selected_end = max(clocks[p]['observation_end'] for p in pp)
        assert full_axis_caps[n] == full and selected_end <= full
        native_caps[str(n)] = dict(periods=pp, last_selected_observation=selected_end, full_axis_last_observation=full,
            ordinary_observation_start=by_separation_start.get(n), share_class='SHARADAR:'+str(n))
    dense_route = cal['expected_input_readset']['typed_bucket']
    source = next(r for r in physical['physical_parts'] if r['source']['bucket']==8)
    assert dense_route['target_ids'] == sorted({n for _,n in dense_pairs})
    assert len(dense_route['physical_group_indexes']) == 13
    assert dense_route['projected_compressed_bytes'] == 25098325
    assert all(source['source_day_max_by_native'][str(n)] == full_axis_caps[n] for _,n in dense_pairs)
    assert physical['planned_input_range'][0] == '1997-12-31'
    assert source['source_day_max'] >= max(native_caps[str(n)]['last_selected_observation'] for _,n in dense_pairs)

    sources = shared['first61_sources']
    assert len(sources) == len(set(sources)) == 61 and set(sources)==set(cal['expected_counts']['source_ids'])
    keys = sorted([p,n,s,'raw'] for p,n in (dense_pairs | overlay_pairs) for s in sources)
    assert len(keys) == len({tuple(k) for k in keys}) == 16287
    left = [k for k in keys if k[0] <= '201912']
    right = [k for k in keys if k[0] > '201912']
    cross = cal['cross_year_resume']
    expected_hashes = dict(all=digest(canonical(keys)), before=digest(canonical(left)), after=digest(canonical(right)))
    assert expected_hashes == dict(all=cal['expected_key_sha256'],before=cross['completed_key_sha256'],after=cross['remaining_key_sha256'])
    assert len(left)==5856 and len(right)==10431 and left+right==keys
    reused = set(dense['201912']) & set(dense['202001'])
    assert len(reused) == cross['dense_native_overlap'] == 45
    kfile=write('expected_keys.json',keys)
    scope=write('expected_scope.json',dict(scoring_profile=profile['profile_version'], original_market_qualification_is_strict_PIT=False,
        clocks=clocks, dense_periods=dense, overlay_periods=transitions, dense_cross_year_native_ids=sorted(reused),
        native_observation_caps=native_caps, key_hashes=expected_hashes, key_counts=dict(all=len(keys),before=len(left),after=len(right)),
        expected_component='raw', source_ids=sources, eligibility_conditioned_on_outcomes=False,
        source_namespaces=dict(base='frozen typed route + source table original locator', overlay='separate accepted physical overlay + original locator'),
        later_A68_checklist=shared['algorithm_input_contracts']))
    return dict(expected_keys=kfile,scope=scope,keys=len(keys),hashes=expected_hashes,
        dense_security_periods=len(dense_pairs),overlay_security_periods=len(overlay_pairs),unique_qualified_natives=6075,
        selected_native_count=len(native_caps), clocks_checked=len(clocks), actual_publication_known=0,
        resume_keys=dict(before=len(left),after=len(right),retained_natives=len(reused)), artificial=fixtures,
        calendar=dict(version=xc.__version__, requested='XNAS', resolved=canonical_calendar.name,
            scope='Local preinstalled XNAS alias exchange schedule independently checked 192 period end and next close pairs'))


if __name__ == '__main__':
    start = time.monotonic()
    print(f'START C75 pid={os.getpid()}',flush=True)
    rc = 2
    result={}
    try:
        result=check()
        rc=0
    except Exception:
        result={'error':traceback.format_exc()}
        print(result['error'],flush=True)
    finally:
        result.update(pid=os.getpid(),exit_code=rc,seconds=time.monotonic()-start,
            rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            controls=READS,total_control_bytes=sum(r['bytes'] for r in READS),
            real_price_payload_reads=0,A68_reads=0,real_formula_calls=0,effects=0)
        assert result['rss_bytes'] <= 1<<30
        write('run_receipt.json',result)
        print(f'END C75 pid={os.getpid()} exit={rc} keys={result.get("keys")} checks={COUNTS["artificial_regressions"]}',flush=True)
    sys.exit(rc)

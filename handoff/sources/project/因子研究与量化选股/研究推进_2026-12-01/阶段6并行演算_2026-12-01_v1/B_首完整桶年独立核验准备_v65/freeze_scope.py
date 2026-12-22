"""Freeze A73's independent target identities and bounded proposed read set."""
from collections import Counter
from datetime import date
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import json
import os
import resource
import sys

import numpy as np

H = Path(__file__).resolve().parent
N = H.parent
A66 = N/'A_正式月度61网格与列式原型_v66'
C79 = N/'C_正式MONTH61资格批次轴_v79'
C76 = N/'C_A68月度61真实校准预期_v76'
A70 = N/'A_月度61真实校准_v70'
A73 = N/'A_首完整桶年共享输入与薄接入_v73'
LIVE = A73/'bucket08_input_v1'
PINS = {
    A66:'ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28',
    C79:'7368e59f9cb616800d51b472b92df0f9ed08526686064d7dcec1567d65d2c82e',
    C76:'a1e5c2ca5f9cb2a25bba12e69b0a5bf58c7a24868f7251d32c9ce6dbec3c1861',
    A70:'fbe5f51feb5e3ef27d2eaf78e91d497133f82e55ff13aed55cad307f8c0bcd95'
}
KEY_SHA = '6f5a2483e235ad46cf80c3ebe983491adcedb0ef541beac56355cdc1633d1cb6'
READS = []


def wire(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def pin(path, data):
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())


def read(path, expected=None):
    size = path.stat().st_size
    assert len({r['path'] for r in READS} & {str(path)}) == 0
    assert sum(x['bytes'] for x in READS)+size <= 64*2**20
    raw = path.read_bytes()
    entry = pin(path,raw)
    assert len(raw)==size and (expected is None or entry['sha256']==expected['sha256'] and (
        'bytes' not in expected or entry['bytes']==expected['bytes']))
    READS.append(entry)
    return raw


def members(root):
    raw = read(root/'delivery_manifest.json',dict(sha256=PINS[root]))
    m = json.loads(raw)
    rows = m.get('files') or m['members']
    if isinstance(rows,dict):
        rows=rows.values()
    return {r.get('relative_path') or str(Path(r['path']).relative_to(root)):r for r in rows}


def save(name,obj):
    with (H/name).open('xb') as out:
        out.write(wire(obj)+b'\n')


def rows(membership,sources):
    return [[period,n,source,'raw'] for period,natives in sorted(membership.items()) for n in natives for source in sources]


def eligibility(raw):
    month_filter=[f'2010{i:02d}' for i in range(1,13)]
    with np.load(BytesIO(raw),allow_pickle=False) as axis:
        ids = axis['ids']
        periods = axis['periods'].tolist()
        assert ids.dtype==np.int64 and len(ids)==21052 and ids.tolist()==sorted(set(ids.tolist()))
        idx=[periods.index(p) for p in month_filter]
        assert axis['next_session_eligible'].shape==(192,2632)
        use = (ids % 64)==8
        def flags(k):
            values = np.unpackbits(axis[k][idx], axis=1, bitorder='little')
            assert not values[:,len(ids):].any()
            return {p:sorted(ids[use & v[:len(ids)].astype(bool)].tolist()) for p,v in zip(month_filter,values,strict=True)}
        return flags('next_session_eligible'),flags('next_session_transition')


def choose_scope(membership, transitions, dates, idx, endpoint_meta):
    used_stress=set()
    selected={}
    for period,natives in sorted(membership.items()):
        primary=natives[0]
        end=dates[period]['observation_endpoint']
        eligible=[n for n in natives if n!=primary and n not in used_stress]
        assert eligible,period

        def description(n):
            # Evidence consists only of location/date metadata. No price, QC
            # payload, output metrics or integrity labels are used to choose.
            ends=[x['day_start'] for x in idx['observations'][str(n)]['windows'] if x['day_start']<=end]
            first=min(ends,default=None)
            gap=(date.fromisoformat(end)-date.fromisoformat(first)).days if first else -1
            return dict(native=n,physical_prefix_first_observation=first,elapsed_days_upper_bound_on_span=gap,
                        exact_endpoint_seen_in_metadata=endpoint_meta[period,n],
                        transition=n in transitions[period])

        def risk(d):
            return (not d['transition'],d['exact_endpoint_seen_in_metadata'],
                    d['elapsed_days_upper_bound_on_span'],d['native'])

        control=description(primary)
        stress=min(map(description,eligible),key=risk)
        used_stress.add(stress['native'])
        selected[period]={'observation_endpoint':end,'score_at':dates[period]['score_at'],
                          'control':control,'stress':stress}
    return selected


def main():
    ea = members(A66)
    ec = members(C79)
    eo = members(C76)
    old = members(A70)
    raw = read(A66/'eligibility_axes.npz',ea['eligibility_axes.npz'])
    membership,transitions = eligibility(raw)
    recipe = json.loads(read(C79/'axis_recipe.json',ec['axis_recipe.json']))
    first = json.loads(read(C79/'first_bucket8_2010_scope.json',ec['first_bucket8_2010_scope.json']))
    baseline = json.loads(read(C79/'check_bucket_08_2010.json',ec['check_bucket_08_2010.json']))
    source = recipe['source_ids']
    assert source==sorted(set(source)) and len(source)==61
    assert membership==first['native_by_month']==baseline['selected_all_eligible_by_month']
    canonical=rows(membership,source)
    assert len(canonical)==len(set(map(tuple,canonical)))==36844
    assert sha256(wire(canonical)).hexdigest()==KEY_SHA==baseline['independent_key_sha256']
    assert len({k[1] for k in canonical})==54 and sum(map(len,membership.values()))==604 and not any(set(membership[p]) & set(transitions[p]) for p in membership)
    clocks=recipe['clocks']
    assert {p:clocks[p]['score_at'] for p in membership}==first['score_at_by_month']

    # Exact frozen A73 controls only. No Parquet data is used to pick the sample.
    manifest=json.loads(read(A73/'INPUT_DATA_MANIFEST.json',dict(bytes=21764,
        sha256='8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29')))
    assert manifest['member_count']==50 and manifest['bytes']==66880960
    a73={x['path']:x for x in manifest['files']}
    completed=json.loads(read(LIVE/'INPUT_COMPLETE.json',a73[str(LIVE/'INPUT_COMPLETE.json')]))
    idx=json.loads(read(LIVE/'native_index.json',a73[str(LIVE/'native_index.json')]))
    grid=json.loads(read(LIVE/'firstyear_input_axis_coverage.json',a73[str(LIVE/'firstyear_input_axis_coverage.json')]))
    assert manifest['run_id']==completed['run_id']=='A73_INPUT_053e54e5267d4e6cb147d5f17870d9e7'
    assert completed['status']=='SHARED_BUCKET08_INPUT_COMPLETE_PENDING_INDEPENDENT_QA'
    registered=dict((x['path'],x) for x in completed['controls'])
    for name in ('native_index.json','firstyear_input_axis_coverage.json'):
        assert registered[str(LIVE/name)]==next(r for r in READS if r['path']==str(LIVE/name))
    assert idx['run_id']==completed['run_id']
    endpoints={(r['period_id'],r['native']):r['exact_endpoint_observed'] for r in grid['targets']}
    assert set(endpoints)=={(p,n) for p,ns in membership.items() for n in ns}
    assert all(endpoints.values()) and grid['exact_endpoint_count']==604
    picks=choose_scope(membership,transitions,clocks,idx,endpoints)
    selected={p:sorted([v['control']['native'],v['stress']['native']]) for p,v in picks.items()}
    sample=rows(selected,source)
    assert len(sample)==len(set(map(tuple,sample)))==1464 and sum(map(len,selected.values()))==24
    assert set(map(tuple,sample))<=set(map(tuple,canonical))
    jan=rows({'201001':membership['201001']},source)
    assert len(jan)==3111==first['known_A70_intersection']['keys']
    save('expected_keys36844.json',canonical)
    save('prespecified_sample1464.json',dict(inspection='NO_RESULT_OR_QUOTE_VALUES_READ_BEFORE_FREEZE',
        source_count=61,security_months=24,keys=sample,key_sha256=sha256(wire(sample)).hexdigest(),picks=picks,
        selection_rule='For each month choose lowest eligible ID as control. For the stress seat prioritize transition, missing exact endpoint, shortest elapsed supported archived date span as of this endpoint, low ID tie break; never repeat a stress ID. The date-span proxy does not certify valid window length, IPO or quality. All 604 exact endpoints are observed in metadata and transition count is zero. Known missing/quality conditions are then checked exhaustively on all keys and via separate synthetic controls.',
        prior_C79_low_two_diagnostic=baseline['preoutcome_independent_sample'], 
        selection_uses_A73_control_only=[r for r in READS if str(LIVE) in r['path']]))
    save('benchmark_axes.json',dict(
        delivery_status='METADATA_ONLY',
        bucket=8,year=2010,key_sha256=KEY_SHA,monthly_security_counts={m:len(v) for m,v in membership.items()},
        june_boundary={'pre':['201001','201002','201003','201004','201005','201006'],
                       'post':['201007','201008','201009','201010','201011','201012']},
        source_ids=source,monthly_axis={p:clocks[p] for p in membership},jan_A70_overlap=jan,
        qualified_security_months=604,all_keys=36844,sample_keys=1464,
        payload_reads=0,old_answers_opened=0))
    groups=completed['source_groups']
    parts=[g['facts'] for g in groups]
    assert len(parts)==13 and sum(g['rows'] for g in groups)==790079
    assert sum(g['bytes'] for g in parts)==63320321
    for i,g in enumerate(parts):
        assert Path(g['path'])==LIVE/'parts'/f'source_rg{i:02d}.parquet'
        assert Path(g['path']).stat().st_size==g['bytes']
    prior=[r for rel,r in old.items() if rel.endswith('/baseline/2010/features.jsonl.gz')]
    assert len(prior)==1 and prior[0]['bytes']==13835089
    refs=completed['public_references']
    assert len(refs)==3 and sum(v['bytes'] for v in refs.values())==301548
    save('proposed_next_readset.json',dict(
        state='FROZEN_BEFORE_INPUT_READ_INPUT_ONLY_RELEASE_OUTPUTS_STILL_HELD',
        A73_tentative_run=completed['run_id'],
        input_pin_origin='A73 exact frozen input manifest; before any body read match accepted manifest, actual stat, run and every bytes/SHA. Same binary buffer hashes and decodes exactly once.',
        A73_cache=[dict(x,source_group=i,rows=groups[i]['rows']) for i,x in enumerate(parts)],
        A73_commit_controls=[g['commit'] for g in groups],A73_other_controls=completed['controls'],
        A73_seen_completion_pin=next(r for r in READS if r['path']==str(LIVE/'INPUT_COMPLETE.json')),
        external_reference_pins=list(refs.values()),prepared_cache_encoded_bytes=63320321,reference_bytes=301548,
        candidates_full_cache=354,cache_input_rows=790079,
        cache_need='13 committed groups for input QA and complete physical locator index. Read each one once, decode selected columns/rowgroup in the same handle in batches; no price replication per source. Keep period-filtered sample data only in own checkpoint.',
        comparison_needed=['A73 accepted full-year committed result/codec locators and run-specific atom/window dictionaries',
                           'A73 accepted resumed identical semantic chunk set and uninterrupted comparator (or its own exact canonical per-key bit/status/full-ordered-dependency proofs plus accepted stream)',
                           'A70 pinned 2010 baseline stream for January intersection only; no other year or duplicate stream'],
        A70_old_2010_baseline_member=prior[0],A70_exact_intersection_keys=3111,
        approved_old_oracle_code=[eo[x] for x in ('freeze_expectations.py','input_qa.py','readback.py')],
        excluded=['raw/original/typed source body or footer re-read','unfrozen A73 generation','old C76 expected value/leaf/cache bodies',
                  'old A70 other years and duplicate stream','labels','efficacy','dependency_windows']))
    save('planning_execution.json',dict(
        pid=os.getpid(),state='METADATA_REBUILT',frozen_input_manifests={str(p):v for p,v in PINS.items()},
        total_read_bytes=sum(x['bytes'] for x in READS),read_events=READS,
        usable_metadata_stress_ids=sorted({x['stress']['native'] for x in picks.values()}),
        readings_status='A73 frozen input manifest / completion / coverage / native index only',
        rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
        real_payload_reads=0,old_answers_opened=0,formula_calls=0,effect_calls=0))
    print(f'B65 PID={os.getpid()} 36844 exact keys, 1464 frozen sample keys, 3111 January overlap',flush=True)


if __name__=='__main__':
    main()

"""Freeze the remaining MONTH61 axis and oracle readsets from existing metadata."""
from collections import Counter
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import runpy
import shutil


HERE=Path(__file__).resolve().parent
NUM=HERE.parent
A91=NUM/'A_MONTH61余63桶正式计划_v91'
A94=NUM/'A_MONTH61桶00余13年计划与事前抽样_v94'
YEARS=tuple(range(2010,2026))
BUCKETS=tuple(x for x in range(64) if x not in (0,8))
OVERLAYS={641563,641950}


def wire(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def verified(path,sha):
    b=path.read_bytes()
    assert sha256(b).hexdigest()==sha,path
    return b


def doc(path,sha):
    return json.loads(verified(path,sha))


def pin(path):
    b=path.read_bytes()
    return dict(path=str(path),bytes=len(b),sha256=sha256(b).hexdigest())


def save(path,obj):
    raw=wire(obj)+b'\n'
    with path.open('xb') as f:f.write(raw)
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def engine_plan():
    path=NUM/'A_MONTH61桶00余13年实际核算_v96/year_2014/production_result.json'
    prod=doc(path,'4b1d9e83fa542ed167cb65863915af65670e3521a73d2c4a4ff49726d6d5bc13')['batches'][0]
    old=NUM/'A_MONTH61输入缓存有界诊断_v95/comparison_result.json'
    lru=doc(old,'fdf30127f2b2016ba13e7ab1d66726ce0a0dd9b8e63c5a26258192231c478aca')
    p=NUM/'B_准备上下文完整性修复_v49/component_reuse.py'
    clock=verified(p,'3fef45306274782b3b512b25c05bf22f23879f5b1cf9c82f1df14cc0926b296d').decode()
    assert 'def aware(v):' in clock and 'datetime.fromisoformat(v)' in clock
    profile=prod['profile_summary']
    return dict(status='OBSERVED_ONE_ACTUAL_YEAR_AND_PROPOSED_ONLY',
        captured_actual_bucket=0,captured_actual_year=2014,captured_native_exit=prod['native_exit'],
        existing_production_result=pin(path),profile=profile,wall_s_with_instrumentation=prod['runtime']['wall_s'],
        a95_local_replay=pin(old),a95_difference=lru['candidate_minus_baseline'],frozen_parse_source=pin(p),
        diagnosis="Engine calculation inclusive dominates this profiled process. Prepared construction is nested "
                  "within calculation. The pack timer contains that generator; it is not standalone codec time. "
                  "The direct encoder, table writer and decoder timings are listed separately and must not be "
                  "added to inclusive ancestors. JSON iterencode, aware clock checks, deepcopy and validity "
                  "predicates are major exclusive call sites. cProfile overhead is uncalibrated.",
        minimal_candidate=dict(change="Memoize the existing aware() result only for exact str inputs, per "
              "process or native prepared scope, with a bounded 16384-entry LRU. Pass misses through the exact "
              "existing parser and validation; cache successes only. Non-string values including actual "
              "datetime objects and subclasses use the original branch. Keep existing UTC offsets and comparison "
              "rules; do not preparse new rows, change lazy short-circuits or alter clock publication status.",
            acceptance=["Exact offset and timezone-aware behavior, invalid and naive clock failure behavior, and future-clock rejection",
                "Frozen sample raw value and type, ordered leaf dependencies, units, reasons and clock evidence",
                "Same whole-result canonical wire digest for tested existing outputs when no intended identity field changes; "
                "compare body digest excluding only the explicitly new execution identity when it is rebound",
                "Positive, null, no-history, mixed-offset and exact-close-plus-one edge paths with limits",
                "New version only, independent side-by-side candidate verification before real adoption"],
            second_step_if_needed="Only after exact replay, consider sharing intrinsic-good checks within sealed "
                "prepared rows while keeping per-target clock checks and the original evaluation order. "
                "Do not remove mutation seals, canonical hashing, copy isolation or source/version checks."),
        a95_candidate_deployed=False,timing_is_not_end_to_end_speedup_claim=True,no_new_benchmark=True)


def overlay_metadata():
    root=NUM/'A_MONTH61校准输入物化_v68'
    manifest=doc(root/'delivery_manifest.json','7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55')
    members={r.get('relative_path'):r for r in manifest['files']}
    commit='materialized_v1/committed_parts/overlay_00.commit.json'
    payload='materialized_v1/committed_parts/overlay_00.parquet'
    ref=members[payload]
    raw=doc(root/commit,members[commit]['sha256'])
    assert (raw['selected_rows'],raw['source_group_rows'])==(778,1234)
    assert raw['payload']['sha256']==ref['sha256'] and raw['payload']['bytes']==ref['bytes']
    return dict(status='CANDIDATE_DUAL_NAMESPACE_COMPOSITION_UNRELEASED',
        frozen_archive=pin(root/'delivery_manifest.json'),commit=pin(root/commit),
        candidate_existing_overlay_payload=dict(path=str(root/payload),bytes=ref['bytes'],sha256=ref['sha256']),
        candidate_prepared_rows=raw['selected_rows'],source_group_rows_before_a68_selection=raw['source_group_rows'],
        natives=sorted(OVERLAYS),raw_body_opens=0,
        behavior="A92 currently verifies the base-only path, not the combined carrier. Compose the existing "
                 "overlay only after separately approving its input scope and exercising per-carrier schema/hash/source "
                 "validation. When the input is explicitly unavailable for an adopted batch, use A92's exact local "
                 "HELD declaration only for the affected native-month keys. Preserve all base keys and record why. "
                 "Existing usable data is not a reason to assign HELD. Never include pre-separation constituents.")


def stage_bucket(a91,a94,axis,loaded,recipe,summary,rows,definition,choose,scope_keys,overlay):
    bucket=rows[0]['bucket']
    prepared,observations,absent,groups=a91['bucket_metadata'](bucket,definition)
    all_m=a91['scheduled_membership'](axis,loaded,bucket)
    _,_,native,flags,_,_=loaded
    trans={m:set(native[(native%64==bucket)&(flags['transition'][i]==1)].tolist())
           for i,m in enumerate(axis.MONTHS)}
    assert all(set(ids)<=(observations.keys()|absent|OVERLAYS) for ids in all_m.values())
    index=dict(observations={str(n):dict(windows=windows) for n,windows in observations.items()})
    index['observations'].update({str(n):dict(windows=[]) for n in absent})
    source_ids=recipe['source_ids']
    production_caps={}
    sample_caps={}
    years=[]
    for row in rows:
        y=row['year']
        membership={m:all_m[m] for m in all_m if m.startswith(str(y))}
        base={m:[n for n in ids if n not in OVERLAYS] for m,ids in membership.items()}
        extras={m:sorted(set(ids)&OVERLAYS) for m,ids in membership.items() if set(ids)&OVERLAYS}
        assert all(base.values()) and len(membership)==12
        assert all(len(ids)==summary[bucket,y]['months'][m]['eligible'] for m,ids in membership.items())
        assert sum(map(len,membership.values()))*61==row['expected_keys']
        assert len({n for ids in membership.values() for n in ids})==row['unique_native']
        assert sum(map(len,extras.values()))*61==row['overlay_keys']
        scope=dict(year=y,membership=base,source_ids=source_ids,keys=row['expected_keys'],
                   canonical_keys_sha256=row['expected_key_sha256'])
        pick=a94['select_year'](dict(exact_scope=scope),recipe,index,trans,choose,scope_keys)
        raw_sample=pick.pop('sample')
        by_month={}
        for m,n,*_ in raw_sample:by_month.setdefault(m,set()).add(n)
        for m,ids in extras.items():by_month[m].update(ids)
        by_month={m:sorted(ids) for m,ids in by_month.items()}
        exact_sample=scope_keys(by_month,source_ids)
        assert len(exact_sample)==len({tuple(k) for k in exact_sample})
        assert len(pick['early_no_history_cases'])*61==row['cached_no_observation_by_endpoint_keys']
        assert all(by_month[m] and set(by_month[m])<=set(membership[m]) for m in by_month)
        assert all(n in by_month[m] for m,ids in extras.items() for n in ids)
        pick['sample_keys']=len(exact_sample)
        pick['sample_keys_sha256']=sha256(wire(exact_sample)).hexdigest()
        pick['sampled_native_ids_by_month']=by_month
        pick['overlay_cases']=extras
        pick['sample_key_materializer']='Frozen B71 scope_keys over sampled_native_ids_by_month and root source_ids.'
        years.append(pick)
        for m,ids in base.items():
            day=recipe['clocks'][m]['observation_endpoint']
            for n in ids:production_caps[n]=max(production_caps.get(n,'1997-12-31'),day)
        for n,cap in pick['selected_native_caps'].items():
            sample_caps[n]=max(sample_caps.get(n,'1997-12-31'),cap)
    paths=sorted(groups)
    loc={p:i for i,p in enumerate(paths)}
    frames=[]
    oracle_ord=[]
    for n,cap in sorted(production_caps.items()):
        for w in sorted(observations.get(n,[]),key=lambda a:(a['path'],a['cache_row_group'])):
            if w['day_start']>cap:continue
            i=len(frames)
            assert w['part_sha256']==groups[w['path']]['sha256']
            frames.append([n,loc[w['path']],w['cache_row_group'],w['rows'],w['day_start'],w['day_end'],w['hash']])
            if n in sample_caps and w['day_start']<=sample_caps[n]:
                oracle_ord.append(i)
    ready_paths=sorted({frames[i][1] for i in oracle_ord})
    references=prepared['public_reference_pins']
    iso=sum(groups[paths[i]]['bytes'] for i in ready_paths)
    refs=sum(x['bytes'] for x in references.values())
    assert refs==301548
    base_read=dict(parts=[groups[p] for p in paths],
                   frame_columns=['native','part_ordinal','cache_row_group','rows_before_clipping','day_start','day_end','frame_sha256'],
                   production_union_frames=frames,production_native_caps=production_caps,
                   explicit_base_no_observations=sorted(set(production_caps)&absent),
                   oracle_frame_ordinals=oracle_ord,oracle_native_caps=sample_caps,
                   oracle_selected_part_ordinals=ready_paths,
                   oracle_full_once_prepared_bytes=iso,oracle_quote_plus_public_reference_bytes=iso+refs,
                   oracle_rows_preclip=sum(frames[i][3] for i in oracle_ord),public_reference_pins=references)
    scope_path=HERE/f'bucket_{bucket:02d}.json'
    ref=save(scope_path,dict(bucket=bucket,years=years,base_input_manifest=prepared['manifest'],
               input_index=prepared['native_index'],input_acceptance=prepared['input_qa'],
               input_acceptance_scope=prepared['input_qa_scope'],base_readset=base_read,
               formula_authority='Materialize an exact year plan using A91 --materialize. A92 unchanged.',
               source_ids=source_ids,overlay=overlay if set(production_caps)&OVERLAYS or any(r['overlay_keys'] for r in rows) else None))
    return dict(bucket=bucket,readset=ref,keys=sum(r['expected_keys'] for r in rows),
        sample_keys=sum(x['sample_keys'] for x in years),base_frames=len(frames),oracle_frames=len(oracle_ord),
        oracle_rows_preclip=base_read['oracle_rows_preclip'],oracle_encoded_upper_bytes=iso+refs,
        input_acceptance_scope=prepared['input_qa_scope'],year_jobs=rows)


def main():
    a91_path=A91/'build_plans.py'
    verified(a91_path,'ee7a818dd6a9ec74f7f0354ff8f8dacc69034c1c388ad986d9d84fb77d6dd4ae')
    a91=runpy.run_path(str(a91_path))
    a94_path=A94/'build_plans.py'
    verified(a94_path,'410fde51167951a57e78773f1fc3cac9b7606c973bfefefea9b604adaec67b2b')
    a94=runpy.run_path(str(a94_path))
    choose,scope_keys,oracle_source=a94['sample_functions']()
    axis,_=a91['load_axis']()
    loaded=axis.authority()
    recipe,summary,_,_,_,_=loaded
    definitions,_,input_pins=a91['authoritative_inputs']()
    c91=doc(A91/'bucket_year_catalog.json','3e7b99da71ff18842a7814637c73acd6046aa10a7a911cd557448e76b129cbb7')
    overlay=overlay_metadata()
    buckets=[]
    for b in (35,44,*[i for i in BUCKETS if i not in (35,44)]):
        jobs=sorted((r for r in c91['jobs'] if r['bucket']==b),key=lambda r:r['year'])
        assert tuple(r['year'] for r in jobs)==YEARS
        for r in jobs:
            item=summary[b,r['year']]
            assert r['expected_key_sha256']==item['canonical_key_sha256'] and r['expected_keys']==item['output_rows']
            assert r['base_encoded_plus_decoded_upper_bytes']<=268435456
            r['readiness_route']='OVERLAY_SCOPE_DECISION_ONLY_FOR_AFFECTED_KEYS' if r['overlay_keys'] else 'BASE_A92_NO_SPECIAL_OVERLAY_INPUT'
            r['unit_version']='A92_FRAMES_PLUS_EXACT_A89_EMPTY_HISTORY'
        buckets.append(stage_bucket(a91,a94,axis,loaded,recipe,summary,jobs,definitions[b],choose,scope_keys,overlay))
    ctl=a91['CTL']
    p08=ctl/'A90恢复2013_B79独验中控限定验收_v1.json'
    k08=doc(p08,'6358a90ac01a9dc073df6224a6bca2e1e611d153422b4f76cbcd8255517b272c')['all16_bucket08_keys']
    p93=NUM/'A_MONTH61桶00三年实际核算_v93/production_result.json'
    p96=NUM/'A_MONTH61桶00余13年实际核算_v96/production_result.json'
    a93=doc(p93,'6337fd328540420d7ce38046a79001ee5dbe91d2659d9771c5381f4151612469')
    a96=doc(p96,'345e031cf23799b71154c067438872596b2880c0b717cd929b6a274c57a69b36')
    done00=a93['total_committed_keys']+a96['total_committed_keys']
    remain=sum(b['keys'] for b in buckets)
    assert (done00,k08,remain)==(480924,557540,28831833)
    assert done00+k08+remain==29870297
    all_jobs=[r for bucket in buckets for r in bucket['year_jobs']]
    assert len(all_jobs)==len({(r['bucket'],r['year']) for r in all_jobs})==992
    assert {bucket['bucket'] for bucket in buckets}==set(BUCKETS)
    rates=[Fraction(r['output_pinned_bytes'],r['actual_keys']) for r in a93['batches']+a96['batches']]
    estimates=[-(-(remain*x).numerator//(remain*x).denominator) for x in (min(rates),max(rates),2*max(rates))]
    free=shutil.disk_usage(HERE).free
    waves=[dict(wave=i//2+1,buckets=[e['bucket'] for e in buckets[i:i+2]],
                keys=sum(e['keys'] for e in buckets[i:i+2]),future_years=sum(len(e['year_jobs']) for e in buckets[i:i+2]))
           for i in range(0,len(buckets),2)]
    deferred=[dict(bucket=r['bucket'],year=r['year'],keys=r['expected_keys'],overlay_keys=r['overlay_keys'])
              for r in all_jobs if r['overlay_keys']]
    assert len(deferred)==4 and sum(x['overlay_keys'] for x in deferred)==2318
    performance=save(HERE/'profile_and_minimal_change.json',engine_plan())
    out=save(HERE/'month61_remaining_schedule.json',dict(status='METADATA_ONLY_NO_RELEASE',
        formal_denominator=29870297,excluded=[
            dict(bucket=0,keys=done00,math_qa_status='Separate independent QA tracked outside this schedule',
                 three_produced_years=pin(p93),thirteen_produced_years=pin(p96)),
            dict(bucket=8,keys=k08,limited_middle_control_acceptance=pin(p08))],
        remaining_keys=remain,bucket_years=len(all_jobs),source_count=61,source_ids=recipe['source_ids'],
        production_input_path='A92 / D74 prepared cache only, no raw fallback',
        input_evidence=input_pins,oracle_frozen_algorithm=oracle_source,
        sample_rule='B74 low-ID control and B71 pressure ranking, unique stress IDs within each year. '
                    'Include every known pre-observation native-month and every required ordinary-overlay native-month. '
                    'B freezes expected values independently before reading a corresponding result.',
        oracle_sample_keys=sum(b['sample_keys'] for b in buckets),total_oracle_frame_rows=sum(b['oracle_rows_preclip'] for b in buckets),
        maximum_oracle_bucket_encoded_upper_bytes=max(b['oracle_encoded_upper_bytes'] for b in buckets),
        resource_limits=dict(formula_workers=2,total_formula_rss_cap_bytes=4*2**30,formula_rss_bytes_per_worker=2*2**30,
            threads_per_process=2,output_bytes_per_job=64*2**20,disk_reserve_bytes=8*2**30,
            decoded_plus_encoded_bytes_per_job=256*2**20,observed_free_bytes=free,
            future_storage_low_high_stress_bytes=estimates,wave_hard_output_bound_bytes=32*64*2**20,
            oracle_per_bucket_strategy='One verified buffer per selected part. Read exact frame ordinals only, '
                'retain original quality, Arrow types, masks and modeled clocks. Reserve continuation budget and '
                'release a separate wider read cap if a measured bucket exceeds prior B80 caps.'),
        overlay_unreleased=overlay,overlay_affected_jobs=deferred,
        ordinary_batch_eligible_after_oracle_count=len(all_jobs)-len(deferred),
        early_no_history_keys=sum(r['cached_no_observation_by_endpoint_keys'] for r in all_jobs),
        waves=waves,buckets=buckets,performance=performance,
        release_pipeline=['Pin metadata for a wave and read the due cache subset only after explicit scope release.',
            'B freezes independent expected raw numeric, unit, clock and leaf dependency after one bounded bucket pass '
            'before opening corresponding results.', 'Release C79 years with an exact Axis/Input/Oracle hash. '
            'Start formula jobs as their oracle and scope are ready, using at most two native workers in total.',
            'Freeze each completed year output, and independently compare while the next cleared jobs run.',
            'Defer only the four mixed-carrier year envelopes until the carrier handling is decided. '
            'Preserve every expected key and continue unaffected production.',
            'Stop the active process cohort before crossing the disk reserve. A new wave is not an authorization.'],
        recovery='Reuse A92 strict commit validation within the same immutable identity. Verify H1/H2 native sidecars, '
            'table set, physical hashes, C79 key digest and exact state/clock/dependency wire. A matching released '
            'baseline skips verified committed groups. Retain bad/partial directories with evidence; issue a scoped '
            'recovery before replaying only uncommitted parts. Do not write a new checkpoint or copy output just '
            'to make a status pass.',
        input_metadata_read_ledger=dict(a91['READS']),prepared_numeric_body_opens=0,original_source_opens=0,
        formula_or_effect_calls=0))
    print(json.dumps(dict(artifact=out,buckets=len(buckets),years=len(all_jobs),keys=remain,
        sample_keys=sum(b['sample_keys'] for b in buckets),
        max_oracle_encoded=max(b['oracle_encoded_upper_bytes'] for b in buckets),estimates=estimates),ensure_ascii=False))


if __name__=='__main__':
    main()

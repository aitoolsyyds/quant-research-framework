"""Produce exact C79 first-bucket execution partitions from small metadata only."""
from datetime import datetime
import json
from pathlib import Path

from optimize import A71, H, Input, P, canonical, digest, need, save

C79=P/'C_正式MONTH61资格批次轴_v79'
A68=P/'A_MONTH61校准输入物化_v68'
A67=P/'A_正式月度61精确预热物理计划_v67'
CTL=P.parents[1]/'中控/新中控接手_2026-12-01'
AUTHORITY={
 C79:'7368e59f9cb616800d51b472b92df0f9ed08526686064d7dcec1567d65d2c82e',
 A68:'7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55',
 A67:'96323369a13623775e2987fdd5d26268bbbdbd98a1c463ee12554e072c2dcf92',
}
KEY_SHA='6f5a2483e235ad46cf80c3ebe983491adcedb0ef541beac56355cdc1633d1cb6'


def freeze_plan():
    input=Input()
    pins={}
    for root,sha in AUTHORITY.items():
        m=input.json(root/'delivery_manifest.json',sha)
        pins[root]={p['relative_path']:p for p in m.get('files',m.get('members'))}
    def get(root,n):
        return input.json(root/n,pins[root][n])
    scope=get(C79,'first_bucket8_2010_scope.json')
    axis=get(C79,'axis_recipe.json')
    independent=get(C79,'check_bucket_08_2010.json')
    current=get(A68,'materialized_v1/targets.json')
    clocks={r['period_id']:r for r in get(A67,'qualification_scoring_clock_profile.json')['periods']}
    sources=axis['source_ids']
    need(len(sources)==len(set(sources))==61,'EXACT_MONTH61_SOURCES')
    months=list(scope['native_by_month'])
    need(months==[f'2010{x:02}' for x in range(1,13)],'TWELVE_COMPLETE_MONTHS')
    lat={d:scope['native_by_month'][d] for d in months}
    native=sorted({n for ns in lat.values() for n in ns})
    cap={int(n):d for n,d in scope['observation_cap_by_native'].items()}
    need(len(native)==54 and set(native)==set(cap),'FIRST_BUCKET_COMPLETE_NATIVE_AXIS')
    score={}
    for month in months:
        r=clocks[month]
        score[month]=dict(observation_endpoint=r['observation_endpoint'],
            signal_available_at=scope['score_at_by_month'][month],qualification_model_clock=r['original_qualification_model_clock'],
            actual_qualification_published_at=None)
        need(score[month]['signal_available_at']==score[month]['qualification_model_clock']
            and datetime.fromisoformat(score[month]['signal_available_at']).second==1,'CONDITIONAL_NEXT_CLOSE_PLUS_ONE')
        need(len(lat[month])==len(set(lat[month]))==scope['batch']['months'][month]['eligible']
             and scope['batch']['months'][month]['overlay_eligible']==0,'FIRST_BUCKET_NO_B5_ROWS')
    for n in native:
        need(cap[n]==max(score[d]['observation_endpoint'] for d in months if n in lat[d]),'PER_NATIVE_OBSERVATION_STOP')

    def keys(periods,ids):
        return sorted((p,n,src,'raw') for p in periods for n in ids if n in lat[p] for src in sources)
    whole=keys(months,native)
    need(len(whole)==len(set(whole))==36844 and len(whole)//61==604 and
         digest(canonical(whole))==scope['batch']['canonical_key_sha256']==independent['independent_key_sha256']==KEY_SHA,
         'FIRST_BUCKET_EXACT_36844_KEYS')
    stages={}
    union=set()
    for label,periods in [('H1',months[:6]),('H2',months[6:])]:
        shards=[]
        chosen=[]
        count=0
        def persist():
            current=keys(periods,chosen)
            need(len(current)==count<=2048 and not union.intersection(current),'OVERLAP_OR_MICROBATCH_TOO_LARGE')
            union.update(current)
            shards.append(dict(sequence=len(shards)+1,native_ids=list(chosen),keys=count,
                              expected_canonical_key_sha256=digest(canonical(current)),
                              first_key=current[0],last_key=current[-1]))
        for n in native:
            weight=sum(n in lat[m] for m in periods)*len(sources)
            if not weight:
                continue
            if count+weight>2048:
                persist()
                chosen=[]
                count=0
            chosen.append(n)
            count+=weight
        if chosen:
            persist()
        subtotal=keys(periods,native)
        need(sum(x['keys'] for x in shards)==len(subtotal),'SEGMENT_COVERAGE')
        stages[label]=dict(periods=periods,keys=len(subtotal),key_sha256=digest(canonical(subtotal)),
                           partition_maximum_observed=max(s['keys'] for s in shards),microbatches=shards)
    need(union==set(whole),'WHOLE_YEAR_NOT_COVERED')
    prev={int(n):d for n,d in current['max_observation_end_by_native'].items()}
    eligible_at_cap=[n for n in native if n in prev and prev[n]>=cap[n]]
    needs_updated=[n for n in native if n not in eligible_at_cap]
    group=scope['reuse']['candidate_bucket_only_2010_preflight']
    need(group['projected_columns_count']==13 and group['selected_compressed_bytes']==25098325 and len(group['metadata_only_groups'])==13,
         'FIRST_BUCKET_PHYSICAL_PROJECTION_ESTIMATE')
    record=dict(status='C79_FIRST_BUCKET_EXACT_METADATA_ONLY_CANDIDATE_PENDING_PRODUCTION_AUTHORITY',
      exact_scope=dict(year=2010,bucket=8,months=months,native_ids=native,eligible_security_months=604,
                       keys=36844,canonical_keys_sha256=KEY_SHA,source_ids=sources,membership=lat,scheduled_clocks=score),
      phase_keys=stages,physical_range_candidate=group,required_native_endpoint_if_source_open=cap,
      current_A68_metadata_reuse_assessment=dict(candidate_natives_at_or_beyond_cap=eligible_at_cap,
            missing_or_short_at_A68_scope=needs_updated,cap_axis_only=True,
            reuse_rule='Matching vendor snapshot, physical source, quality and calendar evidence are necessary. Cap metadata alone does not prove all bars or fresh adoption. An incomplete cache cannot stand in for the missing natives.'),
      max_rows_per_native_calendar=7400,max_initial_raw_keys_per_microbatch=2048,
      implementation_checklist=[
        dict(step='bind_scope',reuse='C79 frozen axis, independent key digest, A67 date/role plan and an explicit separate future production release.',
             work='Do not run the old A69 16,287-only command with a different scope. Build only a caller for released 2010 scope, use the same scoped B49/B52 formulas and real input roles, and attach a new explicit run identity with the same next-close-plus-1s semantics.'),
        dict(step='prepare_market_once',reuse='A63/A68 bounded Arrow physical reader and A67 metadata range proof. B52/C76 calendar, FF3 validity and monthly RF remain separate pinned roles.',
             work='If the new scope and current cache cannot match exactly, open typed bucket 08 once under an exact future readset. Filter in Arrow by the 54 C79 natives, 1997-12-31 lower bound and each native cap. Verify schema/footer, numeric roles and original plus carrier physical IDs. No B5 overlay rows occur in the C79 2010 eligible scope.'),
        dict(step='durable_input',reuse='A69 per-native owned prepared Parquet and durable receipts.',
             work='Store shared plain inputs once plus per-native date grids, source coordinates and independent observed/absent status. Persist the calendar/public reference once. Partition typed base coordinate sidecar by native or pin exact locator rowgroups. Load only selected locals and their prehistory, never global corpus or graph. Physical counts above 7400 require a separate scope decision.'),
        dict(step='stream_calculate_and_encode',reuse='A69 actual Engine.prepare/bind/calculate and A71 Encoder/Decoder; A72 Parquet writer options gated by exact typed readback.',
             work='One native grid at a time, full prefix and same seed. Feed raw row stream directly into a microbatch encoder, with no oversized yearly gzip staging. Keep the immutable shared coordinate sidecar and at most one microbatch graph in memory. Each subgroup may read its native-local sidecar once. Treat absent rows and source-held dependencies explicitly.'),
        dict(step='midyear_resume',reuse='A69 durable prefix/resume with additional C79 microbatch keys.',
             work='Atomically commit H1 microbatches and ordered key manifest, exit, then independently reopen only owned required inputs for H2. Keep the same data/code/clock/axis identity. Preserve native monthly closes, last repair anchor, windows, gates and known missing rows across June–July. Validate and skip existing committed groups. A partially written group is noncurrent; retain evidence before retry.'),
        dict(step='release_year',reuse='C79 independent deterministic sample and A70 January intersection as regression, plus A71 canonical SHA and A72 physical hash checks.',
             work='Check the union of H1/H2 all 36,844 keys, clocks, exact float64 bits, complete ordered leaf/state wire and missing/held counts. Compare recovered run with a separately approved uninterrupted owned-cache run using the same logical output key order. The C79 1,464-key independent all-61 sample is numerical QA and A70 January is a separate regression. Adopt no unapproved variants, labels or efficacy.')
      ],resource_open_items=[
       'This was metadata only. The 25,098,325 encoded quote byte count excludes future control/reference/owned reads; keep separate measured ledgers.',
       'A72 active sample 5,612 largest annual calibration keys is much smaller than 36,844 and cannot certify RAM or compressed size for the full bucket-year.',
       'Use 1 GiB RSS, 2 compute/I/O threads and at least 8 GiB disk reserve as planning values, plus a separate fixed staged-output cap and measured leaf/atom limits before production.',
       'Bit and byte correctness is established on A72 storage only. Actual full-bucket arithmetic, midyear resume and later year carry require an independently adopted run.'
      ],
      control_reads=input.reads,price_body_opens=0,factor_output_reads=0,formula_calls=0,effects=0)
    save(H/'first_bucketyear_thinrunner_plan.json',record)
    print(json.dumps(dict(stage='A72_FIRST_BUCKET_PLAN',keys=len(whole),phase_counts={k:v['keys'] for k,v in stages.items()},
                          microbatches={k:len(v['microbatches']) for k,v in stages.items()},
                          max_microbatch=max(v['partition_maximum_observed'] for v in stages.values()),
                          confirmed_A68_cap_candidate=len(eligible_at_cap),other_native_scope=len(needs_updated)),ensure_ascii=False))


if __name__=='__main__':
    freeze_plan()

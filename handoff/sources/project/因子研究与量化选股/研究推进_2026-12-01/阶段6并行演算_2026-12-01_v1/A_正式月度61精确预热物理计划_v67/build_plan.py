"""A67: exact source byte spans and formal monthly model-clock calibration plan."""
from collections import Counter
from datetime import datetime, timezone, timedelta
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import sys
import time
import traceback
from types import ModuleType
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa

H=Path(__file__).resolve().parent
P=H.parent
BOARD=P.parents[1]
CTL=BOARD/'中控/新中控接手_2026-12-01'
A66=P/'A_正式月度61网格与列式原型_v66'
A66_SHA='ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28'
OVER=P.parent/'阶段5顺序数据验收/B_行情资格规模/missing_prices_increment_v1'
MIB=2**20
FOOTER_CAP=8*MIB
CONTROL_CAP=64*MIB
RSS_CAP=1024*MIB
OUTPUT_CAP=16*MIB
COLUMNS=('ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at',
         'high','low','close','closeadj','closeunadj','volume')
DAY_COLS={'date','lastupdated'}
TEXT_COLS={'ticker'}
I64_COLS={'permaticker','source_row_id'}
NY=ZoneInfo('America/New_York')
ID_AXIS=(641563,641950)


def bootstrap():
    mf=A66/'delivery_manifest.json'
    mr=mf.read_bytes()
    assert sha256(mr).hexdigest()==A66_SHA
    allpins={x['relative_path']:x for x in json.loads(mr)['files']}
    pin=allpins['local_io.py']
    path=A66/'local_io.py'
    body=path.read_bytes()
    assert len(body)==pin['bytes'] and sha256(body).hexdigest()==pin['sha256']
    mod=ModuleType('_a67_a66_io')
    mod.__file__=str(path)
    exec(compile(body,str(path),'exec'),vars(mod))
    mod.HERE=H
    return mod,allpins,[dict(mod.ref(mf,mr),role='control',opens=1),
                         dict(mod.ref(path,body),role='control',opens=1)]


def aware(text):
    t=datetime.fromisoformat(text)
    if t.utcoffset() is None:
        raise ValueError('AWARE_CLOCK_REQUIRED')
    return t.astimezone(timezone.utc)


def latest_of_required(clocks):
    """The derived state is unresolved when any required clock is absent."""
    return None if not clocks or any(t is None for t in clocks) else max(clocks)


def formal_profile(grid):
    period_profiles=[]
    for r in grid['periods']:
        stored=aware(r['stored_delayed_key_clock'])
        old=aware(r['B53_like_score_at'])
        assert stored-old==timedelta(seconds=1)
        assert old.astimezone(NY).date().isoformat()==stored.astimezone(NY).date().isoformat()==r['next_session_decision_date']
        assert aware(r['month_end_qualification_at'])<old
        period_profiles.append(dict(
            period_id=r['period'],observation_endpoint=r['month_end_observation'],
            canonical_monthend_qualification_clock=r['month_end_qualification_at'],
            qualification_effective_date_NY=r['next_session_decision_date'],
            original_qualification_model_clock=r['stored_delayed_key_clock'],
            B53_score_close_candidate=r['B53_like_score_at'],proposed_minimum_score_clock=stored.isoformat(),
            past_B53_guard_has_earlier_clock=True,old_vs_new_seconds=1,eligible_security_months=r['next_session']['eligible'],
            strict_known_at_proven=False,actual_qualification_published_at=None,
        ))
    old=aware(period_profiles[0]['B53_score_close_candidate'])
    new=aware(period_profiles[0]['original_qualification_model_clock'])
    checks=dict(
        B53_close_is_one_second_earlier=old<new,
        proposed_minimum_satisfies_model_qualification=latest_of_required([new,old])<=new,
        one_second_later_required_input_is_rejected=latest_of_required([new,new+timedelta(seconds=1)])>new,
        missing_required_modeled_clock_unresolved=latest_of_required([new,None]) is None,
        no_instant_substitution_all_192=len(period_profiles)==192,
    )
    assert all(checks.values())
    return dict(
        profile_version='MONTH61_FORMAL_CONDITIONAL_NY_QUAL_MODEL_CLOSE_PLUS_ONE_V1_PROPOSAL',
        status='PROPOSED_NOT_PRODUCTION_ADOPTED',periods=period_profiles,
        original_scope='Accepted v2.1 delayed-date historical qualification; selected 489677 security months.',
        recorded_state='CONDITIONAL_DATE_STATE_RECONSTRUCTION_NOT_STRICT_RELEASE_PIT',
        old_profile=dict(scope='B53 four-anchor calculation correctness',
                         score_clock='first session after last monthly observation, at its actual close',
                         qualification_equality='same NY effective date only; old clock precedes the stored qualification model clock'),
        proposed_profile=dict(
            observation='last exchange session in stated output month; no new bars join when the signal clock moves one second',
            qualification='use immutable decision-day output pool and original effective-date/model timestamp',
            score='set to recorded qualification clock, next session close +1 second, for each fixed period. A later required clock holds the key under this fixed schedule; a later scoring profile would need explicit versioning.',
            price='assumed leaf availability is the first strictly next exchange session close per own observation. Traverse the actual formula leaves, retain each original assumed clock and enforce <= score.',
            completion='FF3/RF use actual existing completed-month research-use-not-before model and original archive units. Do not substitute price, period-end or qualification clocks.',
            guard='max(qualification model clock, necessary original input and model completion/public-reference clocks) <= score_at. Nonapplicable dependencies excluded only by the accepted formula, needed missing clock leads to HELD. Store latest_input_available_at separately from effective_requires_at.',
            actual_publication='retained NULL / unknown for membership and observations; even a matching model clock does not prove disclosure, receipt, tradability or strict PIT.',
            scoring_change='Every row changes scoring metadata by one second from B53-like close; if raw value matches later this is a calculation comparison with different registered schedule, never an assertion of timestamp equivalence.'
        ),
        optionally_retain_B53_as_named_date_only_research='Only if separately selected. Document allowance and original stronger model clock in distinct fields; never report exact availability causality as passed.',
        tests=checks,formula_parameters_seed_units_changed=False,label_execution=False
    )


def verify_schema(schema):
    assert len(schema.names)==len(set(schema.names)) and set(COLUMNS)<=set(schema.names)
    for col in COLUMNS:
        t=schema.field(col).type
        if col in DAY_COLS: valid=pa.types.is_date32(t)
        elif col in TEXT_COLS: valid=pa.types.is_string(t) or pa.types.is_large_string(t)
        elif col in I64_COLS: valid=pa.types.is_int64(t)
        elif col=='field_issue_mask': valid=pa.types.is_uint16(t)
        elif col=='available_at': valid=pa.types.is_timestamp(t) and t.tz=='UTC'
        else: valid=pa.types.is_float64(t)
        assert valid,(col,str(t))
    return {c:str(schema.field(c).type) for c in COLUMNS}


def statistics(c):
    s=c.statistics
    if s is None or not s.has_min_max:
        return None
    return s.min,s.max


def source_plans(c,shared,descriptor,timing,ids,months,eligible,read_ledger):
    by_id=descriptor['source']
    immutable={a['bucket']:a for a in descriptor['parts'] if a['kind']=='typed'}
    assert set(immutable)==set(range(64))
    day_caps={}
    for j,n in enumerate(ids):
        where=np.flatnonzero(eligible[:,j])
        if where.size:
            day_caps[int(n)]=timing['periods'][int(where[-1])]['observation_endpoint']
    assert len(day_caps)==6075 and sum(int(x) for x in eligible.sum(axis=1))==489677
    prior_checks=Counter()
    total=Counter()
    per_column=Counter()
    files=[]
    for old in shared['quote_buckets']:
        bucket=old['bucket']
        specification=old['source']
        assert specification==immutable[bucket]
        path=Path(specification['path'])
        before=c.identity(path)
        assert list(before)==old['source_stat'] and path.resolve()==path and specification['kind']=='typed'
        todo=old['groups']
        planned_ids=sorted(n for n in day_caps if n%64==bucket)
        assert planned_ids==old['native_ids'] and max(day_caps[n] for n in planned_ids)==old['upper_date']
        record=dict(bucket=bucket,path=str(path),identity_before=list(before),source_opens=0,
                    reads=[],body_opens=0,body_bytes=0,range_sha256=[])
        read_ledger.append(record)
        class Measured(c.RangeFile):
            def read(self,n=-1):
                start=self.tell()
                raw=super().read(n)
                record['range_sha256'].append(dict(start=start,bytes=len(raw),sha256=sha256(raw).hexdigest()))
                return raw
        with path.open('rb',buffering=0) as stream:
            record['source_opens']=1
            info=os.fstat(stream.fileno())
            assert (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns)==before
            remaining=FOOTER_CAP-total['footer_reads_bytes']
            meter=Measured(stream,before[2],remaining,0)
            try:
                md,footer_start=c.parquet_footer(meter)
            finally:
                record['reads']=meter.events
                record['footer_bytes']=meter.counts['footer']
                total['footer_reads_bytes']+=meter.counts['footer']
        record['identity_after']=list(c.identity(path))
        assert before==tuple(record['identity_after'])
        assert meter.counts['body']==0 and len(meter.events)==3 and md.num_row_groups==specification['row_groups']==len(todo)
        assert md.num_rows==specification['rows']
        schema=md.schema.to_arrow_schema()
        fields=verify_schema(schema)
        groups=[]
        totals_by_field=Counter()
        ranges=[]
        for previous in todo:
            index=previous['row_group']
            group=md.row_group(index)
            dates=statistics(group.column(schema.get_field_index('date')))
            security=statistics(group.column(schema.get_field_index('permaticker')))
            assert group.num_rows==previous['rows']
            assert [x.isoformat() for x in dates]==[previous['date_min'],previous['date_max']]
            prior_checks['A66_stored_date_group_stats']+=1
            possible=[n for n in planned_ids if (security is None or security[0]<=n<=security[1])
                      and dates[0].isoformat()<=day_caps[n] and dates[1].isoformat()>=shared['input_start']]
            spans=[]
            raw_parquet=0
            for col in COLUMNS:
                start,end,u=c.chunk(group,col,schema.get_field_index(col),footer_start)
                totals_by_field[col]+=end-start
                per_column[col]+=end-start
                raw_parquet+=u
                spans.append(dict(column=col,offset=start,end_exclusive=end,compressed_bytes=end-start,parquet_uncompressed_bytes=u))
                ranges.append((start,end))
            size=sum(z['compressed_bytes'] for z in spans)
            old_7={'permaticker','date','closeadj','closeunadj','source_row_id','field_issue_mask','available_at'}
            assert sum(z['compressed_bytes'] for z in spans if z['column'] in old_7)==previous['pinned_existing_7col_compressed_bytes']
            prior_checks['frozen_V15_7_columns_byte_total']+=1
            if previous['pinned_A60_13col_compressed_bytes'] is not None:
                assert size==previous['pinned_A60_13col_compressed_bytes']
                prior_checks['frozen_A60_13_columns_byte_total']+=1
            groups.append(dict(row_group=index,rows=group.num_rows,date_min=dates[0].isoformat(),date_max=dates[1].isoformat(),
                            native_min=None if security is None else int(security[0]),native_max=None if security is None else int(security[1]),
                            may_contain_target_count=len(possible),stat_only_no_candidate=not possible,
                            compressed_bytes=size,parquet_uncompressed_bytes=raw_parquet,chunks=spans))
            total['row_groups']+=1
            total['rows_upper']+=group.num_rows
            total['13_col_compressed_bytes']+=size
            total['parquet_uncompressed_bytes']+=raw_parquet
            if not possible:
                total['future_prunable_groups_by_immutable_stats']+=1
                total['future_prunable_compressed_bytes_by_immutable_stats']+=size
        assert sorted(g['row_group'] for g in groups)==list(range(md.num_row_groups))
        merged=c.merge(ranges)
        assert sum(z-a for a,z in merged)==sum(totals_by_field.values())
        total['files']+=1
        file_sig=dict(source_snapshot_id=by_id['source_snapshot_id'],source_file_id=by_id['source_file_id'],
                      source_archive_parquet_identity_not_rehashed=True,footer_span=record['range_sha256'][-1],
                      before_after_stat=list(before))
        files.append(dict(source=specification,source_identity=file_sig,
             schema=fields,selected_native_ids=planned_ids,source_day_max_by_native={str(n):day_caps[n] for n in planned_ids},
             source_day_min_all=shared['input_start'],source_day_max=old['upper_date'],row_groups=groups,
             total_compressed_bytes=sum(totals_by_field.values()),compressed_by_column=dict(totals_by_field),
             parquet_footer_start=footer_start,footer_read_bytes=meter.counts['footer'],
             legal_half_open_ranges=merged))
        if bucket % 8 == 7:
            print(json.dumps(dict(stage='A67_FOOTERS',pid=os.getpid(),buckets=len(files),
                 groups=total['row_groups'],footer_bytes=total['footer_reads_bytes'])),flush=True)
    assert total['files']==64 and total['row_groups']==731 and total['rows_upper']==45634071
    assert total['footer_reads_bytes']<=FOOTER_CAP and prior_checks['frozen_A60_13_columns_byte_total']==172
    return dict(
        status='EXACT_PARQUET_BYTES_METADATA_ONLY_NOT_NUMERIC_RELEASE',
        planned_input_range=[shared['input_start'],shared['input_end']],logical_columns=list(COLUMNS),
        same_names_as_accepted_A61_A63_physical_columns=True,half_open_spans=True,physical_parts=files,
        source=by_id,source_locator_namespace='Require source_path plus row_group/offset/file ordinal; same original source_file_id can map distinct typed projection/overlay namespace.',
        native_id_range='06,075 exact native IDs by bucket; consume one frozen scope, do not use current ticker.' .replace('06,075','6,075'),
        read_order='For later authorized runs, exact bucket declaration, path identity and digest of original footer are checked before reading one RG at a time. Range reader may merge adjacent chunks only within allowlist; gather IDs/days/columns once. No quote body read occurred here.',
        included_groups='Exact spans for all 731 A66-specified conservative row groups. Any stat-only safe pruning is optional in new approved generation; no sample selection based on numeric values.',
        source_price_bases=descriptor['units'],availability_model_id=descriptor['availability_model_id'],
        source_compressed_bytes_by_column=dict(per_column),totals=dict(total),metadata_cross_checks=dict(prior_checks),
        observed_footer_readers_here=64,body_bytes_here=0,large_body_sha_recomputed=False)

def overlay_plan(c,inputs,shared,desc):
    receipt=inputs.load(CTL/'B5_缺价映射增量中控验收_v1.json','7632029f6dbbc72c6b20f773d11253b7c209adfed768838d5d2b4e7042ea7fa6')
    assert receipt['decision']=='PASS_ORDINARY_PRICE_OVERLAY_ONLY' and receipt['unresolved_preseparation_rows_retained']==55
    manifest=inputs.load(Path(receipt['source']),'923e4b5d2f8c73d3dc444e173a9d1defeb9ea0b82ba2239a55c2431fbc77cb24')
    run=inputs.load(OVER/'run_manifest.json','ac7d1f845d82df8b4c4bee7b20485e08531699779c3dd13b74921e23bc5fa80a')
    mapping=inputs.load(OVER/'mapping_contract.json',manifest['files'][str(OVER/'mapping_contract.json')])
    assert run['status']=='COMPLETE' and run['data_complete'] and manifest['overlay_rows']==run['overlay_rows']==1234
    assert run['unresolved_rows']==manifest['unresolved_rows']==55 and sorted(x['permaticker'] for x in mapping['mappings'])==list(ID_AXIS)
    assert sorted(shared['overlay']['selected_overlap'])==list(ID_AXIS)
    refs={}
    for old in shared['overlay']['bindings']:
        role=old['role']
        path=Path(old['path'])
        assert desc[role]==str(path)
        s=c.identity(path)
        pin=manifest['files'][str(path)]
        assert s[2]==pin['bytes'] and list(s)==old['stat']
        refs[role]=dict(path=str(path),stat=list(s),**pin,metadata_only_stat=True,
                        body_open_count=0,footer_open_count=0,full_hash_computed_now=False)
    pub=refs['overlay_identity']
    assert (pub['path'],pub['bytes'],pub['sha256'])==(run['overlay_path'],run['overlay_bytes'],run['overlay_sha256'])
    return dict(status='EXPLICIT_MAPPING_BOTH_NATIVE_IDS_REQUIRED_FOR_FUTURE_CALIBRATION_NO_OPEN_THIS_PASS',
              native_ids=list(ID_AXIS),bindings=refs,accepted_rows=1234,unassigned_pre_separation_rows=55,
              historical_separation_mapping=[{k:v for k,v in r.items() if k in {'source_ticker','current_snapshot_ticker',
                                'permaticker','security_id','ordinary_observation_start','excluded_unit_native_id','known_at'}} 
                                for r in mapping['mappings']],
              future_needed_physical_columns=list(COLUMNS)+['source_ticker','security_id','snapshot_id','ordinary_start',
                     'identity_mapping_version','mapping_basis','ordinary_observation_ready','mapping_confirmed_in_fixed_snapshot'],
              existing_reader_contract_sha=run['reader_sha256'],
              open_policy='Preserve the old A60 read-scope incident as history. Future use requires separately explicit new scope, a projected read bound to the tiny approved file, prior footer-based ranges and capped bytes. This plan cannot be used as the permission to open it.',
              preunit_policy='55 original unassigned rows remain quarantined. There is no authorized or required numeric read for these rows. Never map candidate_permaticker or excluded unit into ordinary history.',
              join='After separate authorization, use exact native class/date/ordinal, separation bound and G2-equivalent per-field masks. Reject dual-base or conflicting IDs instead of de-duplicating values. A63 typed reader and B5 carrier provenance must both remain explicit.',
              no_overlay_use_now=True,old_incident_inputs_or_caches_reopened=0)


def calibration_plan(c,physical,overlay,clock,axes,previous,shared,codec):
    ids,months,eligible=axes
    by_file={q['source']['bucket']:q for q in physical['physical_parts']}
    b_all=np.bincount(ids%64,weights=eligible.sum(axis=0),minlength=64).astype(np.int64)
    bucket=int(np.argmax(b_all))
    assert bucket==8 and int(b_all[bucket])==max(b_all)
    periods=('201001','201912','202001','202012','202512')
    source_set=shared['first61_sources']
    assert len(source_set)==len(set(source_set))==61
    timed={r['period_id']:r for r in clock['periods']}
    dense_reads=by_file[bucket]
    keys=[]
    rows=[]
    for p in periods:
        native=ids[(ids%64==bucket)&eligible[months.index(p)]].tolist()
        rows.append(dict(bucket=bucket,period_id=p,native_ids=native,raw_keys=len(native)*61,
                         scoring_model_clock=timed[p]['proposed_minimum_score_clock'],
                         data_input_endpoint=timed[p]['observation_endpoint'],scope='FULL_ELIGIBLE_BUCKET_PERIOD'))
        keys.extend((p,n,s,'raw') for n in native for s in source_set)
    assert [x['raw_keys'] for x in rows if x['period_id'] in {'201001','202012','202512'}]==[
        r['expected_rows'] for r in previous['recommended_calibration']['dense_bucket']]
    overlay_rows=[]
    for n in ID_AXIS:
        for i,p in enumerate(months):
            if eligible[i,np.searchsorted(ids,n)]:
                overlay_rows.append(dict(bucket=n%64,period_id=p,native_ids=[n],raw_keys=61,
                     scoring_model_clock=timed[p]['proposed_minimum_score_clock'],
                     data_input_endpoint=timed[p]['observation_endpoint'],
                     scope='SINGLE_OVERLAY_CLASS_EXPLICIT_CALIBRATION'))
                keys.extend((p,n,s,'raw') for s in source_set)
    assert len(overlay_rows)==38 and len(keys)==len(set(keys))
    selected=sorted({n for x in rows for n in x['native_ids']})
    next_horizon=max(x['data_input_endpoint'] for x in rows)
    def choice(part, targets, last):
        match=[r for r in part['row_groups']
               if r['date_min']<= last and r['date_max']>=physical['planned_input_range'][0]
               and (r['native_min'] is None or any(r['native_min']<=n<=r['native_max'] for n in targets))]
        return dict(path=part['source']['path'],bucket=part['source']['bucket'],
                    target_ids=targets,physical_group_indexes=[x['row_group'] for x in match],
                    projected_compressed_bytes=sum(x['compressed_bytes'] for x in match),
                    projected_uncompressed_parquet_column_bytes=sum(x['parquet_uncompressed_bytes'] for x in match),
                    physical_rows_upper=sum(x['rows'] for x in match),
                    columns=list(COLUMNS),source_day_max=last,planned_data_open_count=1 if match else 0,
                    footer_source_pin=part['source_identity']['footer_span'])
    dense=choice(dense_reads,selected,next_horizon)
    overlays=[choice(by_file[n%64],[n],max(x['data_input_endpoint'] for x in overlay_rows if x['native_ids']==[n])) for n in ID_AXIS]
    now_typed=sum(x['projected_compressed_bytes'] for x in [dense,*overlays])
    overlay_upper=overlay['bindings']['overlay_identity']['bytes']
    reference_upper=sum(x['bytes'] for x in shared['reference_inputs'])
    assert reference_upper==301548
    before=sorted(k for k in keys if k[0] in {'201001','201912'})
    after=sorted(set(keys)-set(before))
    x9=next(x for x in rows if x['period_id']=='201912')
    x0=next(x for x in rows if x['period_id']=='202001')
    reused=len(set(x9['native_ids'])&set(x0['native_ids']))
    assert reused>0
    est=round(codec['effective_layered_part_bytes']/codec['keys']*len(keys))
    return dict(
        status='CALIBRATION_PLAN_ONLY_REAL_INPUT_UNOPENED_AND_NOT_RELEASED',
        selection_rule='Use highest native bucket eligible-security-month count across all 192 frozen periods; lowest bucket breaks tie. Entire bucket eligibility retained at five dates. Separately use both overlay classes at all eligible months.',
        selected_bucket=bucket,selected_bucket_density_security_months=int(b_all[bucket]),
        dense_endpoints=rows,overlay_endpoints=overlay_rows,
        expected_counts=dict(dense=sum(x['raw_keys'] for x in rows),overlay=38*61,total=len(keys),
            unique_security_period_pairs=len({(p,n) for p,n,_,_ in keys}),
            expected_component='raw',source_ids=source_set,condition='Keep every key including unresolved and known missing.'),
        expected_key_sha256=sha256(c.canonical(sorted(keys))).hexdigest(),key_serialization='Canonical JSON of lexicographically sorted (period_id, integer native_id, source_id, component_id) tuples encoded as lists.',
        expected_input_readset=dict(typed_bucket=dense,overlay_class_typed_stat_routes=overlays,
         overlay_ordinary_whole_file_size_upper=overlay_upper,overlay_ordinary_numeric_scope_condition='Future authorization only; existing exact overlay stat and mapping are retained. Obtain footer proof and exact field bytes before numeric read. Source hash and full read not requested here.',
         unassigned_preseparation_body_read_budget=0,public_roles_whole_file_bytes=reference_upper,
         typed_compressed_total_exact=now_typed,calibration_compressed_upper_including_overlay_and_reference=now_typed+reference_upper+overlay_upper,
         public_roles=shared['reference_inputs'],reference_read_when_run='Reuse named B52 public reference cache once, same release; preflight signatures, no refetch.'),
        proposed_limits=dict(physical_encoded_range_upper=now_typed+reference_upper+overlay_upper,
         decoded_arrow_per_active_bucket_cap=256*MIB,max_rss=1024*MIB,threads=2,
         new_total_predicted_factor_and_graph_output_cap=64*MIB,local_disk_reserve=8*1024*MIB,
         output_small_sample_geometry_only_bytes=est,
         decoded_budget_detail='Check actual decoded Arrow batches and active retained buffers separately; Parquet uncompressed column byte totals are not Arrow decoded memory. Process one bucket at a time.'),
        cross_year_resume=dict(
            cutoff_period='201912',first_after_resume_period='202001',dense_native_overlap=reused,
            completed_batch_expected_key_count=len(before),remaining_batch_expected_key_count=len(after),
            completed_key_sha256=sha256(c.canonical(before)).hexdigest(),
            remaining_key_sha256=sha256(c.canonical(after)).hexdigest(),
            procedure=[
             'Populate and finish the exact native bucket once under the proposed scoped reader, verifying every approved byte range and feature leaf. Keep a bounded owned normalized Arrow prefix/checkpoint sufficient to resume without reopening quotes or rereading a second full price copy.',
             'Compute into a new attempt until the 2019-12 dense part is committed with actual type/time and dependency checks. Simulate restart after the durable commit.',
             'Resume for 2020-01 and later requested dates. Check window carry and last observed repair anchor, cross-year month-end edges, long-window states, existing source seeds and no repeated source reads. Only target year shards may append.',
             'Against a separately resumed in-memory run over the same already-materialized owned inputs compare all exact keys and raw bit patterns, state, unit, reason, score clock and complete leaf graphs. Pin prior committed scope and forbid changing seeds or reading target-future leaves.',
             'Latest leaf or necessary model/public reference availability must be recomputed from authorized prepared content. Require the clock in qualification_scoring_clock_profile.json or report forecast-free HELD; scope hashes incorporate the score-clock difference from B53.']),
        output_wire=dict(format='A66 sorted packed atoms + Parquet fact state, time and locator dictionaries (candidate)',
           manifest_and_data='Shared bucket-owned physical locator mapping and clock table pinned once, compressed indexed dependency graph outputs split by bucket/year. A distinct overlay source namespace joins the graph with explicit relative source ordinal. Publish manifest only after source-data and dependency checks.',
           emit_no_duplicate_prices=True,window_caches='One typed input bucket stream, per-native shared Arrow folds for month returns, high52, volume and HL. No per-factor rescan. Do not make all-stock price copy.',
           prior_codec_pin='A66 sorted_codec_result.json',raw_numeric_type='float64 bit preserving',numeric_dependencies_actual_clock_required=True),
        after_read_authorization_only=True,actors='Calibration and follow-up independent QA by controller dispatch; no change to existing user efficacy stop.',
        no_values_or_formulas_run_here=True)


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    start=time.monotonic()
    io_module,pins,bootstrap_reads=bootstrap()
    c=io_module
    if (H/'exact_quote_readset.json').exists() or (H/'failed_metadata_attempt.json').exists():
        raise ValueError('A67_REPEAT_REQUIRES_OWNED_EVIDENCE')
    inputs=c.Inputs(dict(control=CONTROL_CAP-sum(r['bytes'] for r in bootstrap_reads)))
    read_ledger=[]
    def inherited(name):
        return inputs.load(A66/name,pins[name])
    try:
        shared=inherited('full_shared_warmup_readset.json')
        q=inherited('qualification_grid.json')
        pre=inherited('delivery_readback.json')
        v4=inherited('sorted_codec_result.json')
        a67_clock=formal_profile(q)
        assert len(a67_clock['periods'])==192 and q['counts']['next_session']['eligible_unique_id']==6075
        assert q['counts']['next_session']['expected_keys']['first61']==29870297
        qa_pin=pins['eligibility_axes.npz']
        with np.load(io.BytesIO(inputs.read(A66/'eligibility_axes.npz',qa_pin)),allow_pickle=False) as z:
            ids=z['ids']
            months=z['periods'].tolist()
            eligible=np.unpackbits(z['next_session_eligible'],axis=1,bitorder='little')[:,:len(ids)].astype(bool)
        assert len(ids)==21052 and months==[x['period_id'] for x in a67_clock['periods']]
        pin=shared['source_descriptor']
        desc=inputs.load(Path(pin['path']),pin)
        assert desc['availability_model_id']=='legacy-first-strictly-next-XNAS-session-close-v1-assumption'
        overlay=overlay_plan(c,inputs,shared,desc)
        source_scope=inputs.load(CTL/'正式样本计算范围_v1.json','80a6468f545eb14c9c9859e276b0de8cb13d114e2076093b90e7f8d8a16d8e6a')
        assert source_scope['fullproduction_released'] is False and source_scope['native_definitions']==527 and source_scope['skip6_unchanged']
        c.save('qualification_scoring_clock_profile.json',a67_clock)
        c.save('overlay_deferred_input_scope.json',overlay)
        print(json.dumps(dict(stage='A67_METADATA_SCOPE_PINNED',pid=os.getpid(),
                              quote_body_budget=0,qualification_source_reopens=0)),flush=True)
        planned=source_plans(c,shared,desc,a67_clock,ids,months,eligible,read_ledger)
        c.save('exact_quote_readset.json',planned)
        cal=calibration_plan(c,planned,overlay,a67_clock,(ids,months,eligible),pre,shared,v4)
        c.save('calibration_scope_and_execution.json',cal)
        actual_footers=sum(r['footer_bytes'] for r in read_ledger)
        assert len(read_ledger)==64 and actual_footers==planned['totals']['footer_reads_bytes']<=FOOTER_CAP
        assert all(r['source_opens']==1 and r['body_bytes']==0 and r['body_opens']==0 for r in read_ledger)
        assert c.rss()<RSS_CAP
        c.save('execution.json',dict(status='A67_METADATA_ONLY_FULL_PLAN_AND_CALIBRATION_SCOPE_READY',pid=os.getpid(),actual_exit=0,
             elapsed_seconds=time.monotonic()-start,control_bytes=sum(r['bytes'] for r in bootstrap_reads+inputs.reads),
             footer_bytes=actual_footers,footer_reads=read_ledger,control_reads=bootstrap_reads+inputs.reads,
             caps=dict(footer=FOOTER_CAP,control=CONTROL_CAP,rss=RSS_CAP,new_output=OUTPUT_CAP,threads=2),
             peak_rss_bytes=c.rss(),quote_body_bytes=0,quote_arrow_value_decodes=0,overlay_all_opens=0,
             qualification_source_opens=0,B51_open_count=0,B53_numeric_output_opens=0,labels=0,effects=0,
             source_big_file_hashes_computed=0,source_formula_calls=0,user_or_root_approval_needed_for_numeric_body=True))
        print(json.dumps(dict(stage='A67_COMPLETE',pid=os.getpid(),totals=planned['totals'],
              calibration_keys=cal['expected_counts']['total'],rss=c.rss()),ensure_ascii=False),flush=True)
    except BaseException:
        c.save('failed_metadata_attempt.json',dict(pid=os.getpid(),native_exit_observed_on_error=1,
              footer_reads=read_ledger,control_reads=bootstrap_reads+inputs.reads,quote_body_bytes=0,
              traceback=traceback.format_exc(),no_source_body_run=True))
        raise


if __name__=='__main__':
    main()

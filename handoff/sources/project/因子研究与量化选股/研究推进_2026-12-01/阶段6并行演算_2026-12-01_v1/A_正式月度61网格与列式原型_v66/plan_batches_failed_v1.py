"""Plan full-month native/year partitions using only owned axes and existing quote metadata."""
from collections import Counter, defaultdict
from pathlib import Path
import json
import os
import shutil
import time

import numpy as np

from local_io import BOARD, CTL, HERE, ROOT, Inputs, MIB, ref, rss, save, identity

GIB=1024*MIB
A60=ROOT/'A_试点网格与物理读集_v60'
CLEAN=ROOT.parent/'阶段5顺序数据验收'
DESC=CLEAN/'G2_既有行情注册适配_v1/source_descriptor.json'
DESC_SHA='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'
FOOTPLAN=ROOT/'A_HT非零投影与长期输入计划_v15/historical_shared_projection_footer_plan.json'
FOOT_SHA='7f49e14c36c435daba0afa45d5a077dc257a13c78cf8d84fec378ef2bf89fec7'
OVERLAY=CLEAN/'B_行情资格规模/missing_prices_increment_v1'
RECIPES={
 'closeadj_monthly47': '42? Use 31 JKP and 16 OSAP. Strict exact month-end closeadj; consecutive calendar endpoints and fixed lag sets; first observed month left boundary with no synthetic prior.',
 'High52':'Twelve calendar months of observed split-adjusted close. For approved nulls reuse existing proved-source-null gate. Skip no unproved price cells.',
 'Price_prc':'Exact last-session nominal closeunadj. Price applies log; prc nominal level. Absent endpoint stays absent with calendar slot evidence.',
 'MaxRet_ReturnSkew':'Target-month daily closeadj pairs and its immediately prior calendar session. Population skew observed-row min15, no compressed gaps.',
 'VolumeTrend':'Last 60 observed monthly volume sums for OLS and separate last 60 calendar month sums for mean. Both min30; retain true zero, preserve actual dates and no selection by output.',
 'CS_HL_three':'High/low/split-close/volume observed history since provider snapshot floor, including earlier repair anchors and previous observed row. Preserve the original source counts, known zero volume, 11/12 spread thresholds and per-key point-in-time caps.',
 'REFERENCE5':'One, six, or 12 complete months depending on source; one prior exchange session for each necessary return endpoint, fixed FF3 Boolean dates and fixed monthly percent RF /2100. Bind daily date/member and original source lines.'
}
COLS=['ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at',
      'high','low','close','closeadj','closeunadj','volume']


def qualifying_axes():
    with np.load(HERE/'eligibility_axes.npz',allow_pickle=False) as f:
        ids=f['ids']
        return ids,f['periods'].tolist(),np.unpackbits(f['next_session_eligible'],axis=1,bitorder='little')[:,:len(ids)].view(bool)


def main():
    start=time.monotonic()
    inputs=Inputs(dict(control=64*MIB))
    desc=inputs.load(DESC,DESC_SHA)
    typed={p['bucket']:p for p in desc['parts'] if p['kind']=='typed'}
    assert set(typed)==set(range(64))
    hist=inputs.load(FOOTPLAN,FOOT_SHA)
    small=inputs.load(A60/'first61_exact_price_readset.json','6a520f92a2330ba7ba277f10cf40ae3a858b46c5490a82d9b153f1e6b5523011')
    assert small['logical_columns']==COLS and len(small['first_sources'])==61
    a60known={(p['source']['bucket'],g['row_group']):g['compressed_bytes'] for p in small['physical_parts'] for g in p['row_groups']}
    overlay=inputs.load(OVERLAY/'mapping_contract.json','b9c851e38c4d749644a1dffc2bb864f58971d3c4fa3db8f8a0584b58a89988d8')
    overlay_evidence=inputs.load(CTL/'B5_缺价映射增量中控验收_v1.json','7632029f6dbbc72c6b20f773d11253b7c209adfed768838d5d2b4e7042ea7fa6')
    mapping_small=inputs.load(A60/'metadata_skip_addendum_v1/metadata_scope_proof.json')
    map_ids=set(mapping_small['overlay_actual_native_scope'])
    assert map_ids=={641563,641950} and overlay_evidence.get('status')
    assert all(str(o) in json.dumps(overlay,ensure_ascii=False) for o in map_ids)
    families=inputs.load(ROOT/'B_正式范围八类最小适配审计_v47/source_index527.json')
    remaining=defaultdict(list)
    for r in families['rows']:
        if r['source_id'] not in small['first_sources']:
            remaining[r['family']].append(r['source_id'])
    assert sum(len(v) for v in remaining.values())==466 and len(families['skip6'])==6
    grid=json.loads((HERE/'qualification_grid.json').read_text())
    ids,months,eligible=qualifying_axes()
    total=int(eligible.sum())
    assert total==grid['counts']['next_session']['eligible_security_months']==489677
    years=[str(x) for x in range(2010,2026)]
    quotes={p['bucket']:p for p in hist['parts']}
    assert set(quotes)==set(typed)
    # Date bounds are exact per native class; an RG's existing broad date min/max
    # only justifies skipping groups that cannot intersect any selected endpoint.
    own_ids=[int(n) for n,ok in zip(ids,eligible.any(axis=0)) if ok]
    latest={}
    for i,native in enumerate(ids):
        where=np.flatnonzero(eligible[:,i])
        if where.size:
            p=grid['periods'][int(where[-1])]
            latest[int(native)]=p['month_end_observation']
    assert len(own_ids)==len(latest)==6075
    bucket_plan=[]
    output_shards=[]
    footprint=Counter()
    accum=Counter()
    annex=[]
    for bucket,p in sorted(typed.items()):
        s=quotes[bucket]
        path=Path(p['path'])
        st=identity(path)
        assert (s['path'],s['bytes'],s['mtime_ns'],s['rows'])==(p['path'],p['bytes'],p['mtime_ns'],p['rows'])
        assert st[2:]==(p['bytes'],p['mtime_ns']) and p['row_groups']==len(s['row_groups'])
        only=ids%64==bucket
        selected=sorted(n for n in own_ids if n%64==bucket)
        assert selected
        horizon=max(latest[n] for n in selected)
        groups=[]
        for rg in s['row_groups']:
            if rg['date_max'] < '1997-12-31' or rg['date_min'] > horizon:
                continue
            k=(bucket,rg['row_group'])
            q=dict(row_group=rg['row_group'],rows=rg['rows'],date_min=rg['date_min'],date_max=rg['date_max'],
                   pinned_existing_7col_compressed_bytes=rg['projected_compressed_column_bytes'],
                   pinned_A60_13col_compressed_bytes=a60known.get(k))
            groups.append(q)
            footprint['rows_upper']+=rg['rows']
            footprint['row_groups']+=1
            footprint['baseline_7_column_upper_bytes']+=rg['projected_compressed_column_bytes']
            footprint['known_13_col_RG_exact_bytes_subset']+=a60known.get(k,0)
            footprint['known_13_col_row_groups']+=int(k in a60known)
        assert groups
        footprint['physical_file_stat_bytes_hard_upper']+=p['bytes']
        bucket_plan.append(dict(bucket=bucket,source=p,source_stat=list(st),native_ids=selected,
           history_from='1997-12-31',upper_date=horizon,required_columns=COLS,
           groups=groups,sort_after_projection='native ID, session date, ordinal; no dedup by value',
           physical_filter='Read each listed RG once. Keep selected native class, from fixed history floor through each class latest endpoint. New physical min/max and exact 13-column offsets can safely prune before numeric opening.'))
        annex.extend(dict(native_id=n,bucket=bucket,last_requested_session=latest[n]) for n in selected)
        for j,year in enumerate(years):
            arr=eligible[12*j:12*(j+1),:][:,only]
            n=int(arr.sum())
            if n:
                shard=dict(bucket=bucket,year=year,eligible_security_months=n,unique_native_this_year=int(arr.any(axis=0).sum()),
                           output_rows=n*61,month56_rows=n*56,reference5_rows=n*5)
                output_shards.append(shard)
                accum[year]+=n*61
    assert len(output_shards)==1024 and sum(x['output_rows'] for x in output_shards)==total*61
    with (HERE/'native_last_warmup_date.jsonl').open('x') as f:
        for item in sorted(annex,key=lambda r:r['native_id']):
            f.write(json.dumps(item,separators=(',',':'))+'\n')
    overlays=sorted(map_ids&set(own_ids))
    assert overlays==[641563,641950]
    overlay_meta=[]
    for name in ('overlay_identity','preunit_candidates'):
        path=Path(desc[name])
        overlay_meta.append(dict(role=name,path=str(path),stat=list(identity(path)),body_read=False))
    shared=dict(
        status='FROZEN_METADATA_READSET_NOT_NUMERIC_RELEASE',
        native_subset_size=len(own_ids),input_start='1997-12-31',input_end='2025-12-31',
        next_session_output_axes='qualification_grid.json and eligibility_axes.npz',
        source_descriptor=inputs.reads[0],
        quote_source_files_opened=0,quote_footer_files_opened_this_task=0,
        prior_footer_manifest_pin=next(p for p in inputs.reads if p['path']==str(FOOTPLAN)),quote_buckets=bucket_plan,
        physical_bounds=dict(footprint),role_columns=COLS,algorithm_input_contracts=RECIPES,
        column_range_preflight='Use A61/A63 exact same role and physical-range plumbing. On later authorized source stage first bind descriptor/file stats, obtain current footer (no prefetch), and compute/pin 13-column RG spans before opening numeric body; do not read an entire file as proof or expand empty selections. V15 contains 7 exact-column totals but not full 13 ranges for the full scope.',
        reference_inputs=small['public_reference_inputs'],
        reference_local_copy_catalog='B_正式供给采用与参考准备_v52/delivery_manifest.json/public_reference_buffers; exact same version, do not redownload',
        body_authorized=False,warmup_time_basis='Modeled first strictly next exchange session close; actual published/available remains NULL. Every row must prove field-specific purpose and mask. One source observation used by multiple definitions is materialized once per bucket.',
        overlay=dict(selected_overlap=overlays,bindings=overlay_meta,requires_explicit_new_reader_plan=True,
            adopted_context='Phase5 B5 immutable overlay for same native security class after separation, no duplication or zero fill. Keep 55 pre-separation unresolved rows quarantined and emit actual missing/unknown per source. A60 empty intersection was correctly limited to pilot and does not extend here.',
            additional_metadata_needed='Before any new numeric body: bind exact overlay and quarantine RG columns and trace IDs or prove exclusion of unassigned source rows from approved maps. Retain source-snapshot/role clock provenance. Never open alias file as key data by filename.'),
        first61_sources=small['first_sources'],read_policy='One shared native bucket/history input. Rows beyond each endpoint may be present in later reusable bucket storage but cannot enter earlier decision leaves. No outcome-based selection.',
        actual_history_boundaries='Missing early long windows remain legitimate SOURCE_NULL or HELD under accepted formula; anchored 1997-12 entry is a snapshot floor, with no pre-1997 fill. Keep source flags and conditional historical scope.')
    shared['algorithm_input_contracts']['closeadj_monthly47']=shared['algorithm_input_contracts']['closeadj_monthly47'].replace('42? Use ','')
    save('full_shared_warmup_readset.json',shared)
    codec=json.loads((HERE/'sorted_codec_result.json').read_text())
    oldcodec=json.loads((HERE/'codec_result.json').read_text())
    rawbytes=total*61
    parts=codec['effective_layered_part_bytes']
    disk=shutil.disk_usage(HERE)
    reserve=8*GIB
    workspace_allowance=2*GIB
    leaf_clock_allowance=1*GIB
    def scenario(mult):
        data=round(parts*rawbytes/codec['keys']*mult)
        return dict(sample_rowbyte_multiplier=mult,output_geometry_bytes=data,
               with_provenance_margin_and_working_cap=data+workspace_allowance+leaf_clock_allowance,
               bytes_left_after_reserve_and_model=disk.free-reserve-data-workspace_allowance-leaf_clock_allowance)
    scenarios=[scenario(x) for x in (.75,1,1.5,2)]
    cutoff=(disk.free-reserve-workspace_allowance-leaf_clock_allowance)/rawbytes
    study={
        'status':'PLANNING_ONLY_NOT_PRODUCTION_RELEASE',
        'main_scope':dict(eligible_security_months=total,native_classes=len(own_ids),months=192,
                first61_rows=rawbytes,MONTH56_rows=total*56,REFERENCE5_rows=total*5,
                case_budget_keeps_source_null_and_held=True),
        'partitions':dict(count=len(output_shards),min_rows=min(x['output_rows'] for x in output_shards),
                max_rows=max(x['output_rows'] for x in output_shards),
                exact_first61_by_year=dict(accum),shards=output_shards),
        'execution_order':['Bind the next-session effective-date grid and complete per-bucket input ranges to frozen qualification, original calendar and data roles. Registry guards can use only their applicable model.',
             'Resolve both overlay classes and source-snapshot physical locator namespaces. Before numeric body, close exact 13-column offsets/encoded byte caps against fresh only-footer using planned parts and retain part identities.',
             'Read eligible classes per physical bucket once; validate parquet stat and actual segment digest, deterministic field quality/missing/availability/observed date. Reuse single accepted FF3/RF/calendar cache.',
             'Use one prepared native timeline and shared month/day endpoints or H-L prefix per security. Use read-through indexed Arrow supply; group outputs by output year. Never compute quote-dependent leaves after the decision or repeat history for each factor/year.',
             'Emit native quoted inputs and all expected FINITE/SOURCE_NULL/HELD outputs. Reconcile each native/year bucket key count to the bitmap before sealing. Cross-year share immutable atom IDs and 128-node path chunks in the bucket generation.',
             'Read back physical model clock axis, raw float64 bits, status, reason, leaf set and each leaf/sequenced group; validate latest=max(required leaf clocks and required independent completion/public reference clocks) for the accepted prepared input. Existing B53 prototype verifies clock preservation, not leaf-clock re-derivation.',
             'Commit only the exact facts/typed dictionary parts and dependency graph for a matching source hash. Maintain exact coverage ledger across all buckets and periods; sample independent A65 oracle at value/clock and edge branches before release.'],
        'restart_identity':['qualification canonical entry and selected axis hash','selected eligible IDs/months','cutoff clock model and actual timestamp unknown policy',
               'source parts stat and projection-range bytes hash','overlay lineage and ordinal-mapping version','all 61 IDs/versions/formula params/units',
               'calendar/FF3/monthly RF exact hashes','input bbox and prefix policy','codec/descriptor versions','batch bucket/year and explicit expected-key hash'],
        'atomic_checkpoint': 'Write data and dictionary pieces into new owned attempt subpath; verify hashes/types/keys/leafs. Publish atomic committed manifest only after close/readback. Window checkpoints processed up to an exact endpoint; committed bucket inputs are reused when resuming year-shards. Retain failed partials with ledgers, never treat glob presence as committed or restart existing full source loop.',
        'maintenance_limitations':['Production storage remains projection and no production formulas ran here.',
              'Must bind per-leaf origin/availability and separate per-source locator namespace when overlay added. Codebook for prototype uses only the B53 single accepted source snapshot.',
              'Current B53 fixed pilot constructor cannot be relabeled as full-range. Reuse bound source kernels and A63 streaming semantics through a formal schedule/bucket adapter.',
              'Other eligible sources may need different decision clocks, multicomponent contracts and full reference pools; 230x under this axis is scale only, not a release.'],
        'codec_resource_model':dict(profile='Single B53 987 key file roundtrip. Scenario scales sample encoding geometry only; dependency density, cross-year sharing, dictionary growth, clock axis cost and lossless code reuse must be measured at full-bucket scale. No production speed extrapolation.',
            sample_old_full_jsonl_uncompressed_bytes=oldcodec['source_full_plain_bytes'],
            sample_original_full_json_gzip_bytes=oldcodec['source_full_gzip_bytes'],
            sample_same_semantics_json_gzip_bytes=oldcodec['same_semantics_jsonl_gzip_bytes'],
            sample_sorted_parts_bytes=parts, sample_rows=codec['keys'],
            post_reserve_calendar_file_free_at_probe_bytes=disk.free,
            min_reserved_local_bytes=reserve,proposed_persistent_clock_margin=leaf_clock_allowance,
            proposed_peak_temp_scratch=workspace_allowance,max_allowed_average_persisted_bytes_per_output_key_from_live_free=cutoff,
            break_even_multiplier_from_live_free=cutoff/(parts/codec['keys']),scenarios=scenarios,
            numeric_launch_condition='Actual separately approved representative native-bucket/year dense+early+late calibration must establish leaf-clock and overlay shape plus projected total+maximum temporary allocations within 8GiB reserve. If storage exceeds that measurement, stop after durable scope and improve encoding or seek a separate authorized capacity decision. No data deletion or cloud transfer authorized.'),
        'future_calibration_first_validation':['one dense full-native bucket with early and return-window warmup, a 202012 cross-check, and a recent month including both supported price-role timing and unknown outputs',
             'test overlay classes through separately pinned exact small source rows and preserve orphan/pre-separation status',
             'test cross-year resume and all-dictionary roundtrip including source-specific clocks. Compare one same-shape uncompressed/encoded writer readback and actual free disk'],
        'other_466_by_family':{k:sorted(v) for k,v in sorted(remaining.items())},
        'skip6_unchanged':families['skip6'], 'still_533_denominator':True,
        'boundary':'Stop before single factor efficacy. No IC, labels, ablations, trading or backtests.',
        'worker_ownership':'B54 handles price-daily open dependency work independently; rest keep their existing adapters, inputs and scope gates. The shared key/clock/codec contracts are reusable if and when validated per family.'
    }
    save('production_batch_plan.json',study)
    save('production_plan_run.json',dict(pid=os.getpid(),actual_exit=0,elapsed_seconds=time.monotonic()-start,
         peak_rss_bytes=rss(),code_control=inputs.reads,numeric_data_opens=0,quote_stat_checks=len(typed)+len(overlay_meta),
         source_quote_body_reopens=0,source_qualification_reopens=0,factor_calls=0,labels=0,effects=0))
    print(json.dumps(dict(pid=os.getpid(),keys=rawbytes,shards=len(output_shards),native=len(own_ids),bounds=dict(footprint),
                          packed_bytes=parts,scaled_scenarios=scenarios),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()

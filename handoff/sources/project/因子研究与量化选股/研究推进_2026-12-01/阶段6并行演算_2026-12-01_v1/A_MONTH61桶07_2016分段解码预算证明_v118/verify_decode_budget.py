"""Recheck recovery decoded-byte bounds using only frozen JSON and public code."""
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path
import json, os, sys
import pyarrow as pa

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
A117=NUM/'A_MONTH61桶07_2016分段恢复准备_v117'
A91=NUM/'A_MONTH61余63桶正式计划_v91'
D74=NUM/'D_其余63桶价量共享缓存准备_v74'
A92=NUM/'A_MONTH61通用富缓存与空历史修复_v92'
PLAN_SHA='b2ed5b4b05ff93878350636bf0a868c5f572dfcb543089751dfa687851a696dc'
SOURCE_SCHEMA_SHA='4dd5ec0e4ff470f43f070649f1c7d65472c3f32a5b1d2c46769fff2468c99530'
book={}


def audit(event,args):
    if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
        path=Path(os.fsdecode(args[0]))
        assert path.suffix not in {'.parquet','.arrow','.gz','.zip','.csv','.npz'}, ('A118_METADATA_ONLY',path)


def load(path,expected=None):
    p=Path(path)
    if p not in book:
        raw=p.read_bytes()
        book[p]=(dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest()),raw)
    pin,raw=book[p]
    if isinstance(expected,str): assert pin['sha256']==expected
    if isinstance(expected,dict): assert pin==expected
    return pin,raw


def doc(path,expected=None):
    pin,raw=load(path,expected)
    return json.loads(raw),pin


def check(ref):
    return doc(ref['path'],ref)[0]


def put(path,value):
    raw=(json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'))+'\n').encode()
    with path.open('xb') as f:f.write(raw)
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def summarise():
    plan,plan_ref=doc(A117/'recovery_plan.json',PLAN_SHA)
    scope_doc,scope_ref=doc(A117/'PLAN_READY.json')
    assert scope_doc['actual_recovery_started'] is False and not Path(plan['fresh_run']).exists()
    release=check(plan['original_annual_release'])
    annual_plan=check(plan['formal_batch_plan'])
    scope=annual_plan['exact_scope']
    native_index=check(plan['source_index'])
    complete=check(plan['prepared_input_complete'])
    cache=check(plan['prepared_manifest'])
    assert cache['input_complete']==plan['prepared_input_complete']
    assert complete['run_id']==native_index['run_id']==cache['run_id'] and complete['bucket']==7
    storage,storage_ref=doc(A91/'bucket_inputs.json',SOURCE_SCHEMA_SHA)
    schema=storage['exact_storage_schema']
    reconstruction={x['intended'] if 'intended' in x else x['name']:x['type'] for x in schema}
    assert len(reconstruction)==37 and [k for k,v in reconstruction.items() if v=='string']==['ticker']
    bools=[k for k,v in reconstruction.items() if v=='bool']
    assert len(bools)==15 and 'ordinary_observation_ready' in bools
    trusted_bools=sorted(set(bools)-{'ordinary_observation_ready'})
    source_counts=complete['counts']
    for name in trusted_bools:
        stat=name.replace('_purpose_quality_ready','_purpose_quality_unknown').replace('_domain_ready','_domain_unknown')
        assert stat!=name and source_counts[stat]==0
    widths={'int64':8,'int32':4,'uint8':1,'uint16':2,'date32[day]':4,'timestamp[ns, tz=UTC]':8,'double':8,'string':0,'bool':0}
    fixed_numeric=sum(widths[v] for v in reconstruction.values())
    assert fixed_numeric==139
    source_rows=complete['observations']
    assert source_rows==cache['prepared_observation_rows']==source_counts['native_observed_rows']==643256
    normalized=source_counts['normalized_arrow_bytes']
    # Minimum bytes for straight fixed-width and string-offset arrays; set aside
    # only the 14 real non-null Boolean value streams. Ignore all validity bytes.
    min_fixed_numeric=fixed_numeric*source_rows
    min_ticker_offsets=4*source_rows
    min_bool_bytes=len(trusted_bools)*(source_rows//8)
    ticker_upper=normalized-min_fixed_numeric-min_ticker_offsets-min_bool_bytes
    assert normalized==97136793 and ticker_upper==4025487

    # Establish a bijection from the frozen source partition commit records to
    # the stable cache path / Parquet row-group used by PreparedCache.native.
    groups={}; group_pins=[]
    for q in complete['source_groups']:
        g=check(q['commit']);group_pins.append(q['commit'])
        assert g['one_row_group_per_native'] is True and g['typed_roundtrip'] is True
        assert g['facts']==q['facts'] and g['rows']==sum(r['rows'] for r in g['records'].values())
        for n,r in g['records'].items():
            key=(g['facts']['path'],r['cache_row_group'])
            assert key not in groups
            groups[key]=(int(n),r['rows'],r['hash'])
    source_map={}
    for n,s in native_index['observations'].items():
        for f in s['windows']:
            key=(f['path'],f['cache_row_group'])
            assert key not in source_map
            source_map[key]=(int(n),f['rows'],f['hash'])
    assert source_map==groups and sum(v[1] for v in source_map.values())==source_rows

    caps={}
    for month, ids in sorted(scope['membership'].items()):
        for n in ids:
            caps[n]=scope['scheduled_clocks'][month]['observation_endpoint']
    segments={}
    hits=defaultdict(list)
    phase_rows=Counter()
    phase_frames=Counter()
    formal_parts={f'{phase}_{n["sequence"]:02d}':n for phase,d in annual_plan['phase_keys'].items()
                  for n in d['microbatches']}
    order=plan['ordered_fresh_process_segments']
    assert len(order)==14 and set(order).isdisjoint(plan['expected_existing_commits'])
    footer_total=0
    encoded_total=0
    # Per input row: 139 bytes fixed width, at most 8 bytes for string offsets
    # incl. any terminal offset, 37 validity and 15 boolean bitmaps at 1 byte
    # per logical row per bitmap. This bound permits any nonempty chunking.
    unit_bytes=fixed_numeric+8+len(schema)+len(bools)
    assert unit_bytes==199
    frame_entries=[]
    for tag in order:
        phase=tag.split('_')[0]
        records=plan['exact_prepared_frames_by_missing_part'][tag]
        assert [r['native'] for r in records]==formal_parts[tag]['native_ids']
        rows=0; encoded=0; paths=set(); keys=set()
        for r in records:
            n=r['native']
            assert r['asof_price_day']==caps[n]
            original=[x for x in native_index['observations'].get(str(n),{'windows':[]})['windows'] if x['day_start']<=caps[n]]
            for f,o in zip(r['frames'],original,strict=True):
                assert {k:v for k,v in f.items() if k!='expected_encoded_body_bytes'}==o
                key=(f['path'],f['cache_row_group'])
                assert key not in keys and (n,f['rows'],f['hash'])==source_map[key]
                keys.add(key)
                hits[key].append(tag)
                rows+=f['rows']; encoded+=f['expected_encoded_body_bytes'];paths.add(f['path'])
                frame_entries.append(dict(segment=tag,phase=phase,path=f['path'],rg=f['cache_row_group'],
                    native=n,rows=f['rows'],frame_hash=f['hash']))
        storage_headers=sum(plan['footer_only_plan_evidence'][p]['encoded_footer_header_bytes'] for p in paths)
        bound=plan['segment_io'][tag]
        assert (rows,encoded,storage_headers)==(bound['rows_preclip'],bound['exact_body_bytes'],bound['exact_footer_bytes'])
        assert sorted(paths)==bound['cache_part_paths']
        phase_frames[phase]+=len(keys);phase_rows[phase]+=rows
        encoded_total+=encoded+storage_headers
        footer_total+=storage_headers
        one_segment_upper=rows*unit_bytes+(ticker_upper if rows else 0)
        assert one_segment_upper<=bound['provisional_arrow_budget']
        segments[tag]=dict(rows=rows,frames=len(keys),encoded_body_bytes=encoded,footer_bytes=storage_headers,
            standalone_tight_upper=one_segment_upper,frozen_provisional_allowance=bound['provisional_arrow_budget'])
    assert max(map(len,hits.values()))==2
    assert all(len(v)==len({s.split('_')[0] for s in v}) for v in hits.values())
    count_by_mult=Counter(map(len,hits.values()))
    rows_by_mult=Counter()
    multiply=[]
    for (p,g),segments_here in sorted(hits.items()):
        n,nrows,h=groups[p,g]
        rows_by_mult[len(segments_here)]+=nrows
        if len(segments_here)==2: multiply.append(dict(path=p,rg=g,native=n,rows=nrows,hash=h,segments=segments_here))
    weighted_rows=sum(k*v for k,v in rows_by_mult.items())
    assert weighted_rows==sum(phase_rows.values())==340493
    assert sum(phase_frames.values())==len(frame_entries)==725
    raw_ticker_total_upper=max(count_by_mult)*ticker_upper
    cumulative_decoded=unit_bytes*weighted_rows+raw_ticker_total_upper
    assert cumulative_decoded==75809081
    old_annual=plan['read_ceiling']['approved_annual_decoded_upper']
    assert cumulative_decoded<=old_annual==76542370
    local_naive=sum(b['frozen_provisional_allowance']+b['encoded_body_bytes']+b['footer_bytes']+301548 for b in segments.values())
    refs=301548*len(segments)
    assert encoded_total==182138936
    frozen_total=plan['read_ceiling']['encoded_prepared_plus_decoded_plus_public_upper']
    assert local_naive==723344118 and encoded_total+cumulative_decoded+refs<=frozen_total==262902978<=256*2**20

    # Source nbytes lower-bound arithmetic checked on primitive, BOOL and
    # UTF8 examples using the installed PyArrow, including all-null timestamps.
    n=257
    assert pa.nulls(n,type=pa.timestamp('ns',tz='UTC')).nbytes>=8*n
    assert pa.array([True]*n,type=pa.bool_()).nbytes>=(n//8)
    assert pa.array(['å',None]*128+['Δ'],type=pa.string()).nbytes>=4*n+258
    assert pa.array([],type=pa.string()).nbytes==0

    runner,runner_raw=load(A92/'thinrunner.py',plan['frozen_a92'])
    assert b'self.cache_decode_bytes+=part.nbytes' in runner_raw
    producer,producer_raw=load(D74/'prepare_bucket.py')
    assert b"counts['normalized_arrow_bytes']+=ready.nbytes" in producer_raw
    planner,pl_raw=load(A91/'build_plans.py')
    assert b'full_cache_normalized_arrow_bytes' in pl_raw
    data=dict(status='PROVED_CUMULATIVE_DECODE_BELOW_FROZEN_A117_LIMIT_METADATA_ONLY',
      frozen_plan=plan_ref,plan_ready=scope_ref,proof_inputs=dict(storage=storage_ref,index=plan['source_index'],
        input_complete=plan['prepared_input_complete'],parts=group_pins,runner=runner,producer=producer,planner=planner),
      total_source_rows=source_rows,decoded_bool_columns=len(bools),counted_non_null_source_bool_fields=trusted_bools,
      source_nbytes=normalized,min_source_fixed_numeric_bytes=min_fixed_numeric,min_source_string_offsets=min_ticker_offsets,
      min_source_boolean_data_bytes=min_bool_bytes,one_complete_bucket_ticker_utf8_max=ticker_upper,
      decoded_row_coefficient=unit_bytes,bitmap_allowance_per_row=len(schema)+len(bools),source_multiplicity_max=2,
      actual_schedule_weighted_rows=weighted_rows,physical_unique_groups=sum(count_by_mult.values()),
      groups_per_read_multiplicity=count_by_mult,rows_per_read_multiplicity=rows_by_mult,
      rows_by_phase=phase_rows,groups_by_phase=phase_frames,segments=segments,
      repeated_frames_detail=multiply,expected_frames_detail=frame_entries,
      decoded_primitive_offsets_bitmap_upper=unit_bytes*weighted_rows,
      decoded_ticker_utf8_upper=raw_ticker_total_upper,proved_global_arrow_upper=cumulative_decoded,
      frozen_A117_annual_decoded_upper=old_annual,encoded_exact_all_stages=encoded_total,
      encoded_footer_bytes_accounted_all_stages=footer_total,encoded_public_ref_total=refs,
      proved_global_combined_upper=encoded_total+cumulative_decoded+refs,frozen_A117_global_combined_upper=frozen_total,
      original_combined_cap=256*2**20,non_additive_per_segment_budget_sum=local_naive,
      source_or_footer_body_reads_here=0,real_calculation_started=False,effects=False,
      technical_notes=[
       'Ready.nbytes counted once per original normalized table. Minimum source byte terms are subtracted to bound all decoded non-null ticker bytes in the whole bucket.',
       'Source has one logical owner per immutable cache path and row group. Recomputed frame use is at most one per phase; shared H1/H2 frames count twice, and every use charges full preclip rows.',
       'The per-row bound permits every validity and Boolean value bitmap to occupy a whole byte per logical row and permits a terminal offset per nonempty ticker chunk. It measures the charged Arrow nbytes and not allocator reservation or process RSS.',
       'Per-segment Arrow allowances permit a loose maximum at entry. Adding those allowances does not represent the maximum cumulative Arrow nbytes for this fixed row-group partition.',
       'A117 retains its runtime cumulative measured-byte check and unchanged 2 GiB worker guard. Prior owned checkpoint proof reads are tracked separately.'],
      pyarrow_version=pa.__version__,control_files=len(book))
    pin=put(HERE/'decode_budget_proof.json',data)
    print(json.dumps(dict(proof=pin,rows=weighted_rows,phase_rows=phase_rows,groups=count_by_mult,rows_by_mult=rows_by_mult,
                          decoded=cumulative_decoded,combined=encoded_total+cumulative_decoded+refs,cap=256*2**20),ensure_ascii=False))


if __name__=='__main__':
    sys.addaudithook(audit)
    summarise()

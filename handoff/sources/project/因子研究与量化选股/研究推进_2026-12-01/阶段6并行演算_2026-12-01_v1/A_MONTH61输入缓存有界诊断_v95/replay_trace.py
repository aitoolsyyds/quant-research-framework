"""Replay one frozen A93 native-frame trace through the input reader only."""
import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import time


HERE=Path(__file__).resolve().parent
NUM=HERE.parent
A92=NUM/'A_MONTH61通用富缓存与空历史修复_v92'
A93=NUM/'A_MONTH61桶00三年实际核算_v93/year_2010'
A91=NUM/'A_MONTH61余63桶正式计划_v91'
CONTROL='e6f912b16eac8cf3e05b48ff278d587557f3299c2cf4443b88e3704bf9793e75'
A92_SHA='4e39198506adacf66ea945973693a0ad55b7d73d42b116a669a4ce835169e0d5'
BUDGET=dict(encoded_bytes_per_scheme=54817381,rss_bytes_per_scheme=2*2**30,
            candidate_cached_arrow_buffer_bytes=64*2**20,candidate_cache_entries=1024,
            output_bytes=32*2**20,disk_reserve_bytes=8*2**30,threads=2)
FIELDS=('path','cache_rg','observed_rows','selected_rows','excluded_after_native_cap','bytes_arrow','logical_hash')


def digest(raw):return sha256(raw).hexdigest()


def wire(x):return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def pin(path,body):return dict(path=str(path),bytes=len(body),sha256=digest(body))


def read(path,expected=None):
    path=Path(path)
    body=path.read_bytes()
    identity=pin(path,body)
    if isinstance(expected,str):
        assert identity['sha256']==expected,path
    elif expected is not None:
        assert expected==identity,path
    return body,identity


def doc(path,expected=None):return json.loads(read(path,expected)[0])


def ready_room():
    used=sum(p.stat().st_size for p in HERE.rglob('*') if p.is_file())
    assert used<=BUDGET['output_bytes']
    assert shutil.disk_usage(HERE).free>=BUDGET['disk_reserve_bytes']
    peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    assert peak<=BUDGET['rss_bytes_per_scheme']
    return peak


def save(name,value):
    path=HERE/name
    body=wire(value)+b'\n'
    ready_room()
    used=sum(p.stat().st_size for p in HERE.rglob('*') if p.is_file())
    assert used+len(body)<=BUDGET['output_bytes']
    with path.open('xb') as f:f.write(body)
    return pin(path,body)


def boot():
    _,launcher=read(A92/'thinrunner.py',A92_SHA)
    sys.path.insert(0,str(A92))
    import thinrunner as runner
    assert runner.LAUNCHER_SHA==A92_SHA and runner.RSS_CAP==BUDGET['rss_bytes_per_scheme']
    return runner,launcher


def freeze():
    runner,launcher=boot()
    report=doc(A93/'production_result.json',CONTROL)['batches'][0]
    assert (report['bucket'],report['year'],report['actual_keys'])==(0,2010,34038)
    assert report['native_exit']==0 and report['exact_planned_keys'] is True
    plan=doc(report['plan']['path'],report['plan'])
    axis=plan['exact_scope']
    assert axis['canonical_keys_sha256']==report['key_sha256']
    pins=doc(A91/'bucket_inputs.json','4dd5ec0e4ff470f43f070649f1c7d65472c3f32a5b1d2c46769fff2468c99530')
    input0=pins['inputs_by_bucket']['0']
    assert report['prepared_input']==input0['manifest'] and input0['full_cache_encoded_bytes']==54817381
    index=doc(input0['native_index']['path'],input0['native_index'])
    trace=doc(report['native_invocation']['path'],report['native_invocation'])
    historical=trace['owned_native_events']
    caps=runner.native_endpoints(axis)
    ordered=[dict(phase=phase,part=node['sequence'],native=n,cap=caps[n])
             for phase in ('H1','H2') for node in plan['phase_keys'][phase]['microbatches']
             for n in node['native_ids']]
    selected=[w for t in ordered for w in index['observations'][str(t['native'])]['windows']
              if w['day_start']<=t['cap']]
    assert len(ordered)==trace['counts']['engine_native_calls']==96
    assert len(selected)==len(historical)==1147
    assert [(w['path'],w['cache_row_group'],w['hash'],w['rows']) for w in selected]==[
        (w['path'],w['cache_rg'],w['logical_hash'],w['observed_rows']) for w in historical]
    assert {w['path'] for w in selected}=={p['path'] for p in input0['prepared_cache_parts']}
    assert len({(e['path'],e['cache_rg']) for e in historical})==595
    ready_room()
    before=dict(uptime=subprocess.check_output(['uptime'],text=True).strip(),
        logical_cpus=int(subprocess.check_output(['sysctl','-n','hw.logicalcpu'],text=True).strip()),
        memory_bytes=int(subprocess.check_output(['sysctl','-n','hw.memsize'],text=True).strip()),
        snapshot_top_cpu=subprocess.check_output(
            "ps -axo pid=,%cpu=,comm= | sort -k2,2nr | head -8",shell=True,text=True).splitlines())
    proof=save('benchmark_scope.json',dict(status='FROZEN_BEFORE_PREPARED_PAYLOAD',
        scope_claim="Compare actual decode/verification work and projected-bit equivalence for this one trace. "
                    "Collect one baseline/candidate timing pair; no speed claim for formula, codec or full runs.",
        comparison_order=['baseline','lru'],replicates_per_scheme=1,limits=BUDGET,launcher=launcher,
        plan=report['plan'],invocation_trace=report['native_invocation'],report_sha256=CONTROL,
        input_manifest=input0['manifest'],native_index=input0['native_index'],part_pins=input0['prepared_cache_parts'],
        native_requests=ordered,archived_events=historical,initial_load=before,
        avoid_os_page_cache_control=True,stage_timer_excludes_comparator_digests=True,
        file_body_opens_so_far=0,formula_calls=0))
    print(json.dumps(proof,ensure_ascii=False),flush=True)


def test_lru_control(candidate,runner):
    initial=candidate.frame_cache_bytes
    entries=candidate.frame_cache_entries
    candidate.frame_cache_entries=1
    data=runner.pa.table({'x':[1,2,3]})
    large=runner.pa.table({'x':list(range(125))})
    candidate._retain(('first',0),'identity',data)
    assert candidate._lookup(('first',0),'identity') is data
    try:
        candidate._lookup(('first',0),'changed_source_identity')
    except ValueError as error:
        assert str(error)=='VERIFIED_FRAME_IDENTITY_CHANGED'
    else:
        raise AssertionError('Changed frame pin must reject')
    candidate._retain(('second',0),'second-id',data)
    assert candidate._lookup(('first',0),'identity') is None and candidate.evictions==1
    candidate.frame_cache_bytes=data.get_total_buffer_size()
    candidate._retain(('oversized',0),'large-id',large)
    assert ('oversized',0) not in candidate.frames
    candidate.frames.clear()
    candidate.retained_bytes=candidate.peak_retained_bytes=candidate.evictions=0
    candidate.frame_cache_bytes=initial
    candidate.frame_cache_entries=entries
    return dict(stable_hit=True,changed_identity_rejected=True,evicted_by_entry_limit=True,
                oversize_skips_retention=True)


def run(mode,scope_sha):
    scope=doc(HERE/'benchmark_scope.json',scope_sha)
    runner,launcher=boot()
    assert scope['launcher']==launcher and scope['limits']==BUDGET
    runner.pa.set_cpu_count(2)
    runner.pa.set_io_thread_count(2)
    rx=runner.Inputs()
    raw,carrier,projection,fields,descriptor,rich=runner.frozen_context(rx)
    plan=doc(scope['plan']['path'],scope['plan'])
    allowed=set()
    complete,index,owned_root,schema=runner.prepared_metadata(
        rx,scope['input_manifest'],plan['exact_scope'],projection.SCHEMA,rich,allowed)
    assert len(schema)==37 and allowed=={Path(p['path']) for p in scope['part_pins']}
    assert sum(p['bytes'] for p in scope['part_pins'])==BUDGET['encoded_bytes_per_scheme']
    opens=Counter()

    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
        path=Path(os.fsdecode(args[0])).absolute()
        if path.suffix.lower() not in {'.parquet','.zip','.gz','.npz','.feather','.csv'}:return
        assert path in allowed and not opens[path],f'Unexpected data file open: {path}'
        opens[path]+=1

    sys.addaudithook(audit)
    args=(rx,carrier,projection,schema,complete,index,owned_root)
    if mode=='baseline':
        cache=runner.PreparedCache(*args)
        controls={}
    else:
        from prepared_frame_lru import PreparedFrameLRU
        cache=PreparedFrameLRU(*args,frame_cache_bytes=BUDGET['candidate_cached_arrow_buffer_bytes'],
                               frame_cache_entries=BUDGET['candidate_cache_entries'])
        controls=test_lru_control(cache,runner)
    projections=[]
    elapsed=cpu=0.0
    segments={}
    usage_before=resource.getrusage(resource.RUSAGE_SELF)
    total_start=time.perf_counter()
    try:
        for target in scope['native_requests']:
            t0,c0=time.perf_counter(),time.process_time()
            table=cache.native(target['native'],target['cap'])
            dt,dc=time.perf_counter()-t0,time.process_time()-c0
            elapsed+=dt
            cpu+=dc
            s=segments.setdefault(target['phase'],dict(native_calls=0,wall_s=0.0,cpu_s=0.0))
            s['wall_s']+=dt
            s['cpu_s']+=dc
            s['native_calls']+=1
            assert table.schema.equals(projection.SCHEMA,check_metadata=True)
            projections.append(dict(target,rows=len(table),bit_digest=projection.exact_hash(table)))
            assert cache.encoded_bytes<=BUDGET['encoded_bytes_per_scheme']
            assert runner.rss()<=BUDGET['rss_bytes_per_scheme']
        loop_wall=time.perf_counter()-total_start
        usage_after=resource.getrusage(resource.RUSAGE_SELF)
        assert set(opens)==allowed and all(x==1 for x in opens.values())
        requests=cache.cache_physical_events if mode=='baseline' else cache.frame_requests
        archived=scope['archived_events']
        assert len(requests)==len(archived)==1147
        assert [{k:e[k] for k in FIELDS} for e in requests]==[{k:e[k] for k in FIELDS} for e in archived]
        if mode=='baseline':
            assert requests==archived
            retained=0
            hash_reviewed=0
            hits=evictions=0
        else:
            hits=sum(e['cache_hit'] for e in requests)
            evictions=cache.evictions
            assert hits>0 and evictions==0
            retained=cache.peak_retained_bytes
            hash_reviewed=len(cache.frames)
            for (path,_),(identity,table,_) in cache.frames.items():
                assert runner.stat(path)==identity[0] and projection.exact_hash(table)==identity[2]
                assert table.schema.equals(rich,check_metadata=True) and len(table)==identity[3]
        assert sum(m.counts['body']+m.counts['footer'] for m in cache.meters)==cache.encoded_bytes
        result=dict(mode=mode,pid=os.getpid(),scope_sha256=scope_sha,
            status='PASS_INPUT_TRACE_ONLY',request_count=len(requests),cache_hits=hits,
            decoded_frames=len(cache.cache_physical_events),full_frame_hashes_rechecked_after_timer=hash_reviewed,
            frame_cache_buffer_peak_bytes=retained,cache_evictions=evictions,candidate_control_checks=controls,
            file_open_counts={str(k):v for k,v in sorted(opens.items())},
            encoded_bytes=cache.encoded_bytes,encoded_footer_bytes=sum(m.counts['footer'] for m in cache.meters),
            decoded_arrow_bytes=cache.cache_decode_bytes,decoded_rows=cache.rows_read,
            peak_rss_bytes=runner.rss(),wall_input_native_s=elapsed,cpu_input_native_s=cpu,
            loop_wall_including_projected_verification_s=loop_wall,
            loop_cpu_user_s=usage_after.ru_utime-usage_before.ru_utime,
            loop_cpu_system_s=usage_after.ru_stime-usage_before.ru_stime,phase_segments=segments,
            order_and_full_37_field_hash_sha256=digest(wire([{k:e[k] for k in FIELDS} for e in requests])),
            projected_output_schema=str(projection.SCHEMA),projected_order_and_bits_sha256=digest(wire(projections)),
            projection_digests=projections,errors=0,source_opens=0,formula_or_effect_calls=0)
        artifact=save(mode+'_result.json',result)
        print(json.dumps(dict(artifact=artifact,mode=mode,decoded=result['decoded_frames'],hits=hits,
            encoded=result['encoded_bytes'],decoded_arrow=result['decoded_arrow_bytes'],
            rss=result['peak_rss_bytes'],wall=elapsed,cpu=cpu),ensure_ascii=False),flush=True)
    finally:
        cache.close()


if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('mode',choices=('freeze','baseline','lru'))
    cli.add_argument('--scope-sha256')
    options=cli.parse_args()
    if options.mode=='freeze':
        freeze()
    else:
        assert options.scope_sha256
        run(options.mode,options.scope_sha256)

"""Prove the generic routing and scheduling with owned synthetic inputs."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from build_wave import A92, HERE, RUNNER_SHA, document, save
from dispatch_wave import WAVE_SHA, dispatch_job, load_scheduler


def reject(action,message):
    try:
        action()
    except ValueError as err:
        assert str(err).startswith(message),str(err)
    else:
        raise AssertionError(f'Missing rejection {message}')


def write(path,body):
    with path.open('xb') as f:
        f.write(body)
    return binding(path,body)


def binding(path,body):
    return dict(path=str(path),bytes=len(body),sha256=sha256(body).hexdigest())


def verify_bucket(runner,fixture,rx,carrier,projection,rich,engine,bucket,year):
    owned=HERE/'synthetic'/f'bucket_{bucket}'
    owned.mkdir()
    plan,old,ss,refs,geo,ns,_=fixture.packet(
        owned,rx,carrier,projection,rich,engine,runner.PreparedCache,bucket,year,save,write)
    scope=plan['exact_scope']
    primary,absent=scope['native_ids']
    old.close()
    payload=old.wanted
    source=old.index['observations'][str(primary)]['windows'][0]
    primary_old=Path(source['path'])
    raw=primary_old.read_bytes()
    assert payload[str(primary_old)]==binding(primary_old,raw)
    full=runner.pq.ParquetFile(runner.pa.BufferReader(raw)).read(use_threads=False)
    assert full.schema.equals(rich,check_metadata=True) and len(rich)==37
    part_root=owned/'parts'
    part_root.mkdir()
    part=part_root/'prepared.parquet'
    prepared=write(part,raw)
    first=dict(source,path=str(part),part_sha256=prepared['sha256'])
    idx=dict(run_id=f'SYNTHETIC_{bucket}',accepted_range=['1997-12-31','2025-12-31'],
        source_carriers=ns['carriers'],observations={str(primary):dict(windows=[first])},
        natives_without_observations=[absent],native_coverage_unresolved=[],blocking_input_issues=False,
        base_clock_inconsistency_rows=0,duplicate_native_date_rows=0)
    idx_pin=save(owned/'native_index.json',idx)
    complete=dict(run_id=idx['run_id'],bucket=bucket,status=runner.D74_CLEAN_STATUS,
        observations=len(full),controls=[idx_pin],source_groups=[dict(facts=prepared)],
        natives_without_observations=[absent],native_coverage_unresolved=[])
    root_link=save(owned/'INPUT_COMPLETE.json',complete)
    handoff=dict(run_id=idx['run_id'],bucket=bucket,status=runner.D74_CLEAN_STATUS,
        contract=runner.D74_CONTRACT,schema=runner.D74_SCHEMA,prepared_observation_rows=len(full),
        input_complete=root_link,source_body_read_once=True,no_fallback_to_source=True)
    handoff_link=save(owned/'INPUT_DATA_MANIFEST.json',handoff)
    paths=set()
    C,I,root,schema=runner.prepared_metadata(rx,handoff_link,scope,projection.SCHEMA,rich,paths)
    assert root==part_root and schema.equals(rich,check_metadata=True) and paths=={part}
    wrong=dict(scope,bucket=35 if bucket==44 else 44)
    reject(lambda:runner.prepared_metadata(rx,handoff_link,wrong,projection.SCHEMA,rich,set()),
           'EXACT_D74_SHARED_FULL_ARROW_CACHE')
    cache=runner.PreparedCache(rx,carrier,projection,schema,C,I,root)
    early=f'{year}09'
    cutoff=scope['scheduled_clocks'][early]['observation_endpoint']
    try:
        actual=cache.native(primary,cutoff)
        want=full.filter(runner.expiry(full['date'],cutoff)).sort_by([('date','ascending')]).select(projection.SCHEMA.names)
        assert len(actual)>0 and cache.cache_physical_events[0]['excluded_after_native_cap']>0
        assert actual.schema.equals(want.schema,check_metadata=True)
        assert projection.exact_hash(actual)==projection.exact_hash(want)
        assert cache.cache_physical_events[0]['logical_hash']==projection.exact_hash(full)
        count=len(cache.cache_physical_events)
        empty=cache.native(absent,cutoff)
        assert len(empty)==0 and len(cache.cache_physical_events)==count
        target=runner.concrete_target(scope,absent,early)
        result=list(engine.calculate(absent,empty,ss,refs,ns,[target],'a'*64))
        assert len(result)==61 and set(x['source_id'] for x in result)==engine.catalog.keys()
        assert all(x['state']=='SOURCE_NULL' and x['raw_value'] is None and
                   x['unit_basis']==engine.catalog[x['source_id']]['unit'] for x in result)
    finally:
        cache.close()
    # Corrupt only one unprojected, post-cutoff open value. Both projected results
    # would be identical even without the rich full-frame check.
    open_idx=full.schema.get_field_index('open')
    opened=full['open'].to_pylist()
    opened[-1]=opened[-1]+0.25
    assert full['date'][-1].as_py().isoformat()>cutoff
    changed=full.set_column(open_idx,full.schema[open_idx],runner.pa.array(opened,type=full['open'].type))
    assert projection.exact_hash(changed.select(projection.SCHEMA.names))==projection.exact_hash(full.select(projection.SCHEMA.names))
    sink=runner.pa.BufferOutputStream()
    runner.pq.write_table(changed,sink,compression='zstd')
    changed_pin=write(part_root/'changed_open.parquet',sink.getvalue().to_pybytes())
    target_ref=dict(first,path=changed_pin['path'],part_sha256=changed_pin['sha256'])
    bad=runner.PreparedCache(rx,carrier,projection,schema,dict(source_groups=[dict(facts=changed_pin)]),
                            dict(observations={str(primary):dict(windows=[target_ref])}),root)
    try:
        reject(lambda:bad.native(primary,cutoff),'EXACT_OWNED_NATIVE_ARROWS')
        assert sum(m.counts['body'] for m in bad.meters)>0
    finally:
        bad.close()
    return dict(bucket=bucket,year=year,rich_schema_fields=37,positive_rows=len(actual),
        full_hash_before_projection=True,post_cutoff_unprojected_open_corruption_rejected=True,
        original_projection_hash=projection.exact_hash(actual),wrong_bucket_rejected=True,
        explicit_empty_native_cache_reads=0,empty_history_contract_keys=61,
        empty_history_units=Counter(x['unit_basis'] for x in result))


def main():
    assert sha256((A92/'thinrunner.py').read_bytes()).hexdigest()==RUNNER_SHA
    sys.path.insert(0,str(A92))
    import thinrunner as runner
    import artificial_fixture as fixture
    rx=runner.Inputs()
    runner.pa.set_cpu_count(2)
    runner.pa.set_io_thread_count(2)
    _,carrier,projection,_,_,rich=runner.frozen_context(rx)
    engine=runner.calculation_engine(rx,runner.CALC_ART)
    (HERE/'synthetic').mkdir()
    seen=[]
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
        p=Path(os.fsdecode(args[0])).absolute()
        if p.suffix in {'.parquet','.zip','.gz','.csv'}:
            assert p.is_relative_to(HERE/'synthetic'),f'Unexpected data payload {p}'
            seen.append(str(p))
    sys.addaudithook(audit)
    proof=[verify_bucket(runner,fixture,rx,carrier,projection,rich,engine,b,y)
           for b,y in [(35,2019),(44,2020)]]
    wave=document(HERE/'wave_plan.json',WAVE_SHA)
    sample=[]
    for p in wave['ordered_jobs'][:6]:
        j=dispatch_job(p,HERE/'fake_unreleased_scope.json','f'*64)
        assert j['calendar_year']==p['year'] and j['bucket']==p['bucket']
        assert j['argv'][j['argv'].index('--bucket')+1]==str(p['bucket'])
        assert j['argv'][j['argv'].index('--year')+1]==str(p['year'])
        # The same PTY scheduler is exercised using commands with no factor imports.
        j['argv']=[sys.executable,'-c',f"import time; print({j['year']!r},flush=True);time.sleep(.035)"]
        j['cwd']=str(HERE)
        sample.append(j)
    out=load_scheduler()['dispatch'](sample,HERE/'synthetic'/'scheduler_logs')
    assert out['max_concurrent_children']==2 and out['automatic_retries']==0
    assert set(x['year'] for x in out['results'])=={j['year'] for j in sample}
    assert all(r['exit']==0 for r in out['results'])
    result=save(HERE/'verification.json',dict(status='PASS_ARTIFICIAL_ONLY',checks=proof,
        native_pty_jobs=[j['year'] for j in sample],native_pty_high_water=2,native_pty_exits=0,
        synthetic_data_open_events=len(seen),real_prepared_opens=0,original_sources_opened=0,
        actual_factor_calls=0,effect_calls=0))
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':
    main()

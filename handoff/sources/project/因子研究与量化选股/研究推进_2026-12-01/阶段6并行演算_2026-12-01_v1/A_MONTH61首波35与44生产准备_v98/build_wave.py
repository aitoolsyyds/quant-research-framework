"""Materialize the first two A97 buckets using frozen A92/A91 axes."""
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
A92=NUM/'A_MONTH61通用富缓存与空历史修复_v92'
A97=NUM/'A_MONTH61余62桶正式排程_v97'
BUCKETS=(35,44)
YEARS=tuple(range(2010,2026))
RUNNER_SHA='4e39198506adacf66ea945973693a0ad55b7d73d42b116a669a4ce835169e0d5'


def read(path,expected):
    path=Path(path)
    raw=path.read_bytes()
    binding=dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())
    assert (binding['sha256']==expected if isinstance(expected,str) else binding==expected),path
    return raw,binding


def document(path,expected):
    return json.loads(read(path,expected)[0])


def save(path, value):
    raw=json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()+b'\n'
    with path.open('xb') as f:f.write(raw)
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def main():
    manifest=document(A92/'delivery_manifest.json',
        'b66e1b4c357034adbff0b8682d250e944748f03451f6149e47bb6255bb4c0887')
    pins={x['relative_path']:x for x in manifest['files']}
    for name in ('thinrunner.py','batch_axis.py','commit_guard.py','runtime_config.json','frozen_a73.py','artificial_fixture.py'):
        read(A92/name,pins[name]['sha256'])
    sys.path.insert(0,str(A92))
    import batch_axis as ax
    import thinrunner as runner
    assert runner.LAUNCHER_SHA==RUNNER_SHA
    wave=document(A97/'month61_remaining_schedule.json','d4865aeb9370606c488da2662e6d8b01062d226875c08c7342277fb3ce659db3')
    assert wave['waves'][0]['buckets']==list(BUCKETS)
    loaded=ax.authority()
    rx=runner.Inputs()
    _,_,projected,_,_,rich=runner.frozen_context(rx)
    assert len(rich)==37 and len(projected.SCHEMA)==34
    jobs={}
    oracle={}
    for b in BUCKETS:
        q=next(s for s in wave['buckets'] if s['bucket']==b)
        proof=document(q['readset']['path'],q['readset'])
        assert proof['input_acceptance_scope']=='INDEPENDENT_FRAME_HASH_SCHEMA_AND_MODEL_CLOCK'
        assert proof['overlay'] is None
        oracle[b]=q['readset']
        expected={s['year']:s for s in q['year_jobs']}
        samples={s['year']:s for s in proof['years']}
        assert set(expected)==set(samples)==set(YEARS)
        for y in YEARS:
            plan=ax.formal_plan(b,y,loaded)
            scope=plan['exact_scope']
            annual=expected[y]
            assert len(runner.staged_phase_axis(plan))==scope['keys']==annual['expected_keys']==samples[y]['full_keys']
            assert scope['canonical_keys_sha256']==annual['expected_key_sha256']==samples[y]['full_key_sha256']
            assert annual['overlay_keys']==0 and annual['base_encoded_plus_decoded_upper_bytes']<=runner.CAP['encoded_plus_arrow']
            paths=set()
            complete,idx,_,schema=runner.prepared_metadata(rx,proof['base_input_manifest'],scope,
                                                            projected.SCHEMA,rich,paths)
            assert schema.equals(rich,check_metadata=True) and {str(p) for p in paths}<={p['path'] for p in proof['base_readset']['parts']}
            assert complete['bucket']==scope['bucket'] and idx['accepted_range']==['1997-12-31','2025-12-31']
            assert not runner.OVERLAY_IDS.intersection(scope['native_ids'])
            label=f'{b:02d}_{y}'
            dest=A92/f'run_bucket{label}_a98'
            assert not dest.exists(),dest
            bind=save(HERE/f'bucket{label}_plan.json',plan)
            template=dict(profile=runner.PROFILE,checkpoint_schema_version=runner.COMMIT_VERSION,
                verifier_sha256=runner.VERIFIER_SHA,launcher_sha256=runner.LAUNCHER_SHA,
                batch_axis_code_sha256=runner.AXIS_CODE_SHA,runtime_config_sha256=runner.RUNTIME_SHA,
                peak_rss_cap_bytes=runner.RSS_CAP,empty_history_unit_members=runner.A89_UNITS,
                bucket=b,year=y,run_path=str(dest),batch_plan=bind,prepared_manifest=proof['base_input_manifest'],
                expected_keys=scope['keys'],batch_key_sha256=scope['canonical_keys_sha256'],
                independent_input_acceptance_sha256=proof['input_acceptance']['sha256'],
                released_phases=['baseline'],real_factor_execution_released=False,
                independent_expectations_sha256=None)
            argv=[sys.executable,'-B','-u',str(A92/'thinrunner.py'),'--real','--phase','baseline','--bucket',str(b),
                '--year',str(y),'--batch-plan',bind['path'],'--prepared-manifest',template['prepared_manifest']['path'],
                '--run-dir',str(dest),'--release','<exact_controller_release_path>']
            jobs[b,y]=dict(bucket=b,year=y,job_id=label,expected_keys=scope['keys'],
                expected_key_sha256=scope['canonical_keys_sha256'],
                microbatches=sum(len(s['microbatches']) for s in plan['phase_keys'].values()),
                phase_keys={p:s['keys'] for p,s in plan['phase_keys'].items()},
                expected_independent_samples=samples[y]['sample_keys'],
                independent_sample_key_sha256=samples[y]['sample_keys_sha256'],
                early_no_history_cases=samples[y]['early_no_history_cases'],
                base_read_bytes_upper=annual['base_encoded_plus_decoded_upper_bytes'],
                prepared_paths=sorted(map(str,paths)),argv_after_release=argv,release_template=template)
    ready=[jobs[b,y] for y in YEARS for b in BUCKETS]
    assert len(ready)==32 and len({s['job_id'] for s in ready})==32
    assert sum(s['expected_keys'] for s in ready)==949404
    assert sum(s['expected_independent_samples'] for s in ready)==46848
    assert sum(len(s['early_no_history_cases']) for s in ready)==2
    free=shutil.disk_usage(HERE).free
    assert free>=runner.CAP['disk']+32*runner.OWNED_OUTPUT_CAP
    result=save(HERE/'wave_plan.json',dict(status='FROZEN_METADATA_ONLY_NO_ACTUAL_EXECUTION',
        route='Frozen A92 baseline executable, D74 37-column validation, A89 empty-history units, no candidate cache.',
        buckets=list(BUCKETS),years=list(YEARS),ordered_jobs=ready,
        expected_keys=949404,independent_samples=46848,oracle_metadata=oracle,
        released_value_outcomes_generated=False,release_index_filename='A98首波35与44实际演算放行索引_v1.json',
        actual_scope_activation='Only after B92 frozen independent expectations and exact middle-control release.',
        max_parallel_processes=2,per_process_threads=2,per_process_rss_bytes=runner.RSS_CAP,
        per_year_output_limit=runner.OWNED_OUTPUT_CAP,encoded_plus_decoded_limit=runner.CAP['encoded_plus_arrow'],
        disk_reserve_bytes=runner.CAP['disk'],planning_free_disk_bytes=free,
        measured_metadata_control_bytes=rx.count['control'],real_prepared_payload_opens=0,factor_effect_calls=0))
    print(json.dumps(result,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()

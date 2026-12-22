"""Parameterize the frozen A98 planning and PTY pattern for later A97 buckets."""
import argparse
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import sys

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
A92=NUM/'A_MONTH61通用富缓存与空历史修复_v92'
A97=NUM/'A_MONTH61余62桶正式排程_v97'
A98=NUM/'A_MONTH61首波35与44生产准备_v98'
CTL=HERE.parents[2]/'中控/新中控接手_2026-12-01'
SCHEDULE_SHA='d4865aeb9370606c488da2662e6d8b01062d226875c08c7342277fb3ce659db3'
BASELINE='4e39198506adacf66ea945973693a0ad55b7d73d42b116a669a4ce835169e0d5'
BUCKETS=set(range(64))-{0,8,35,44}
YEARS=set(range(2010,2026))


def read(path,expected):
    p=Path(path)
    raw=p.read_bytes()
    pin=dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
    assert (pin['sha256']==expected if isinstance(expected,str) else pin==expected),p
    return raw,pin


def doc(path,expected):
    return json.loads(read(path,expected)[0])


def save(path,obj):
    raw=json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()+b'\n'
    with path.open('xb') as f:f.write(raw)
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def common():
    manifest=doc(A92/'delivery_manifest.json','b66e1b4c357034adbff0b8682d250e944748f03451f6149e47bb6255bb4c0887')
    pins={x['relative_path']:x['sha256'] for x in manifest['files']}
    for name in ('thinrunner.py','batch_axis.py','commit_guard.py','runtime_config.json','frozen_a73.py','artificial_fixture.py'):
        read(A92/name,pins[name])
    assert pins['thinrunner.py']==BASELINE
    sys.path.insert(0,str(A92))
    import batch_axis as ax
    import thinrunner as runner
    return ax,runner


def frozen_schedule():
    s=doc(A97/'month61_remaining_schedule.json',SCHEDULE_SHA)
    owned={x['bucket']:x for x in s['buckets'] if x['bucket'] in BUCKETS}
    axes={(b,j['year']):j for b,x in owned.items() for j in x['year_jobs']}
    assert set(owned)==BUCKETS and set(axes)=={(b,y) for b in BUCKETS for y in YEARS}
    assert sum(j['expected_keys'] for j in axes.values())==27882429
    assert {k for k,v in axes.items() if v['overlay_keys']}=={(27,2024),(27,2025),(30,2024),(30,2025)}
    return owned,axes


def validate_config(value,axes):
    assert value['status']=='A101_EXACT_WAVE_PLANNING_SCOPE' and value['A97_schedule_sha256']==SCHEDULE_SHA
    wave=value['wave_id']
    assert isinstance(wave,str) and re.fullmatch('[a-z0-9_]{3,40}',wave),wave
    buckets=value['buckets']
    years=value['years']
    assert type(buckets) is list and 1<=len(buckets)<=2 and buckets==sorted(set(buckets)) and set(buckets)<=BUCKETS
    assert type(years) is list and years and years==sorted(set(years)) and set(years)<=YEARS
    active={(b,y) for b in buckets for y in years}
    assert active<=axes.keys()
    for label,ids in value.get('explicit_local_overlay_hold_candidates',{}).items():
        assert re.fullmatch(r'\d{2}_\d{4}',label)
        b,y=map(int,label.split('_'))
        assert (b,y) in active and axes[b,y]['overlay_keys']>0
        assert ids==axes[b,y]['overlay_native_ids']
    return wave,buckets,years


def prepared_plan(args):
    config_path=args.config.resolve()
    assert config_path.parent in (HERE,CTL)
    raw,config_pin=read(config_path,args.config_sha256)
    config=json.loads(raw)
    available,axes=frozen_schedule()
    wave,buckets,years=validate_config(config,axes)
    target=HERE/'waves'/wave
    target.parent.mkdir(exist_ok=True)
    assert not target.exists(),target
    ax,runner=common()
    loaded=ax.authority()
    rx=runner.Inputs()
    _,_,projection,_,_,rich=runner.frozen_context(rx)
    assert len(rich)==37 and len(projection.SCHEMA)==34
    handoffs={b:doc(available[b]['readset']['path'],available[b]['readset']) for b in buckets}
    oracle={(b,q['year']):q for b,r in handoffs.items() for q in r['years']}
    target.mkdir()
    jobs=[]
    for y in years:
        for b in buckets:
            label=f'{b:02d}_{y}'
            plan=ax.formal_plan(b,y,loaded)
            scope=plan['exact_scope']
            declared=axes[b,y]
            proof=handoffs[b]
            assert len(runner.staged_phase_axis(plan))==scope['keys']==declared['expected_keys']
            assert scope['canonical_keys_sha256']==declared['expected_key_sha256']
            assert declared['base_encoded_plus_decoded_upper_bytes']<=runner.CAP['encoded_plus_arrow']
            overlay=declared['overlay_native_ids']
            holds=config.get('explicit_local_overlay_hold_candidates',{}).get(label,[])
            route=('OVERLAY_INPUT_DECISION_PENDING' if overlay and not holds else
                   'BASE_WITH_EXACT_LOCAL_OVERLAY_HELD_IF_AUTHORIZED' if holds else 'D74_BASE_A92')
            paths=set()
            if route!='OVERLAY_INPUT_DECISION_PENDING':
                C,I,_,S=runner.prepared_metadata(rx,proof['base_input_manifest'],scope,
                                                 projection.SCHEMA,rich,paths,holds)
                assert S.equals(rich,check_metadata=True) and C['bucket']==b
                assert I['accepted_range']==['1997-12-31','2025-12-31']
                assert {str(p) for p in paths}<={p['path'] for p in proof['base_readset']['parts']}
            else:
                assert set(overlay)<=set(scope['native_ids'])
            plan_ref=save(target/f'bucket{label}_plan.json',plan)
            out=A92/f'run_bucket{label}_a101_{wave}'
            assert not out.exists(),out
            template=dict(profile=runner.PROFILE,checkpoint_schema_version=runner.COMMIT_VERSION,
                verifier_sha256=runner.VERIFIER_SHA,launcher_sha256=runner.LAUNCHER_SHA,
                batch_axis_code_sha256=runner.AXIS_CODE_SHA,runtime_config_sha256=runner.RUNTIME_SHA,
                peak_rss_cap_bytes=runner.RSS_CAP,empty_history_unit_members=runner.A89_UNITS,
                bucket=b,year=y,run_path=str(out),batch_plan=plan_ref,prepared_manifest=proof['base_input_manifest'],
                expected_keys=scope['keys'],batch_key_sha256=scope['canonical_keys_sha256'],
                independent_input_acceptance_sha256=None,independent_expectations_sha256=None,
                released_phases=['baseline'],real_factor_execution_released=False)
            if holds:
                template['unavailable_ordinary_overlay_ids']=holds
            j=oracle[b,y]
            assert j['full_key_sha256']==scope['canonical_keys_sha256']
            argv=[sys.executable,'-B','-u',str(A92/'thinrunner.py'),'--real','--phase','baseline','--bucket',str(b),
                '--year',str(y),'--batch-plan',plan_ref['path'],'--prepared-manifest',template['prepared_manifest']['path'],
                '--run-dir',str(out),'--release','<exact_controller_release_path>']
            jobs.append(dict(job_id=label,bucket=b,year=y,expected_keys=scope['keys'],
                expected_key_sha256=scope['canonical_keys_sha256'],route=route,overlay_keys=declared['overlay_keys'],
                oracle_anchor_count=j['sample_keys'],oracle_anchor_sha256=j['sample_keys_sha256'],
                early_history=j['early_no_history_cases'],prepared_paths=sorted(map(str,paths)),
                phase_keys={p:s['keys'] for p,s in plan['phase_keys'].items()},
                microbatches=sum(len(p['microbatches']) for p in plan['phase_keys'].values()),
                base_read_bytes_upper=declared['base_encoded_plus_decoded_upper_bytes'],
                argv_after_release=argv,release_template=template))
    free=shutil.disk_usage(HERE).free
    assert free>=runner.CAP['disk']+2*runner.OWNED_OUTPUT_CAP
    p=save(target/'wave_plan.json',dict(status='A101_METADATA_ONLY_UNRELEASED',config=config_pin,
        A97_schedule_sha256=SCHEDULE_SHA,wave_id=wave,buckets=buckets,years=years,ordered_jobs=jobs,
        expected_keys=sum(j['expected_keys'] for j in jobs),
        oracle_sample_keys=sum(j['oracle_anchor_count'] for j in jobs),
        oracle_metadata_by_bucket={str(b):available[b]['readset'] for b in buckets},
        frozen_runner_sha256=BASELINE,threads_per_process=2,process_limit=2,rss_cap=runner.RSS_CAP,
        year_output_cap=runner.OWNED_OUTPUT_CAP,cache_encoded_and_decoded_cap=runner.CAP['encoded_plus_arrow'],
        reserve_disk=runner.CAP['disk'],free_disk_now=free,prepared_body_opens=0,factor_effect_calls=0))
    print(json.dumps(p,ensure_ascii=False))


def read_releases(index,expected):
    assert index.resolve()==index and index.parent==CTL,index
    r=doc(index,expected)
    assert r['status']=='A101_EXACT_WAVE_JOBS_RELEASED' and r['max_parallel_processes']==2
    assert r['effect_authorized'] is False and r['baseline_A92_unchanged'] is True
    plan_ref=r['wave_plan']
    p=Path(plan_ref['path'])
    assert p.parent.parent==HERE/'waves' and p.name=='wave_plan.json',p
    wave=doc(p,plan_ref)
    assert p.parent.name==wave['wave_id'] and r['wave_config']==wave['config']
    doc(Path(wave['config']['path']),wave['config'])
    author={(b['bucket'],b['year']):b for b in wave['ordered_jobs']}
    listed=r['releases']
    entries={(b['bucket'],b['year']):b for b in listed}
    assert entries and len(entries)==len(listed) and set(entries)<=author.keys()
    expected_buckets={b for b,_ in entries}
    ready=r['bucket_independent_expected_ready']
    inputs=r['bucket_independent_input_acceptance']
    assert set(ready)==set(inputs)=={str(b) for b in expected_buckets}
    for b in expected_buckets:
        ready_path=Path(ready[str(b)]['path'])
        input_path=Path(inputs[str(b)]['path'])
        assert ready_path.resolve()==ready_path and ready_path.is_relative_to(NUM) and ready_path.name=='EXPECTED_READY.json'
        assert input_path.resolve()==input_path and (input_path.is_relative_to(NUM) or input_path.parent==CTL)
        doc(ready_path,ready[str(b)])
        doc(input_path,inputs[str(b)])
    jobs=[]
    reviewed=set()
    for planned in wave['ordered_jobs']:
        b,y=planned['bucket'],planned['year']
        if (b,y) not in entries:
            continue
        assert planned['route']!='OVERLAY_INPUT_DECISION_PENDING',planned['job_id']
        item=entries[b,y]
        individual=Path(item['path'])
        assert individual.resolve()==individual and individual.parent==CTL
        rel=doc(individual,item['sha256'])
        values=dict(planned['release_template'],real_factor_execution_released=True,
            independent_expectations_sha256=ready[str(b)]['sha256'],
            independent_input_acceptance_sha256=inputs[str(b)]['sha256'])
        assert all(rel.get(k)==v for k,v in values.items()),planned['job_id']
        assert rel['independent_expectations_path']==ready[str(b)]['path']
        assert rel['independent_numeric_samples']==planned['oracle_anchor_count'] and item['keys']==planned['expected_keys']
        assert rel['stop_before_efficacy'] is True and rel['efficacy_started'] is False
        assert rel.get('unavailable_ordinary_overlay_ids',[])==values.get('unavailable_ordinary_overlay_ids',[])
        for m in (rel['batch_plan'],rel['prepared_manifest'],*rel['empty_history_unit_members'].values()):
            marker=(m['path'],m['sha256'])
            if marker not in reviewed:
                read(m['path'],m)
                reviewed.add(marker)
        assert not Path(rel['run_path']).exists(),(planned['job_id'],'use scoped recovery for started run')
        argv=list(planned['argv_after_release'])
        argv[-1]=str(individual)
        jobs.append(dict(year=planned['job_id'],bucket=b,calendar_year=y,release=str(individual),
            release_sha256=item['sha256'],argv=argv,cwd=str(A92),env=dict(OPENBLAS_NUM_THREADS='2',
                OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2',A73_FIRST_YEAR_RELEASE_SHA256=item['sha256'])))
    return p.parent,jobs


def scheduler():
    src=A98/'dispatch_wave.py'
    raw,_=read(src,'2068e91c2e709e457ee1dd5bb1d07fed3b6c6dbfa16cc48c7d214248cecd3bd7')
    sys.path.insert(0,str(A98))
    ns={'__file__':str(src),'__name__':'_a101_a98_dispatch_support'}
    exec(compile(raw,str(src),'exec'),ns)
    return ns['load_scheduler']()['dispatch']


@contextmanager
def owner():
    with (HERE/'production_wave.lock').open('a+b') as f:
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


def main():
    parser=argparse.ArgumentParser()
    commands=parser.add_subparsers(dest='command',required=True)
    prepare=commands.add_parser('prepare')
    prepare.add_argument('--config',type=Path,required=True)
    prepare.add_argument('--config-sha256',required=True)
    for cmd in ('check','dispatch'):
        child=commands.add_parser(cmd)
        child.add_argument('--index',type=Path,required=True)
        child.add_argument('--index-sha256',required=True)
        if cmd=='dispatch':
            child.add_argument('--archive',required=True)
    args=parser.parse_args()
    if args.command=='prepare':
        prepared_plan(args)
    elif args.command=='check':
        _,jobs=read_releases(args.index,args.index_sha256)
        print(json.dumps(dict(jobs=jobs,actual_formula_calls=0),ensure_ascii=False))
    else:
        assert re.fullmatch('[a-z0-9_]{3,40}',args.archive)
        with owner():
            wave,jobs=read_releases(args.index,args.index_sha256)
            common()
            archive=wave/args.archive
            archive.mkdir()
            save(archive/'execution_binding.json',dict(index=dict(path=str(args.index),sha256=args.index_sha256),
                jobs=jobs,max_parallel=2,effect_authorized=False))
            result=scheduler()(jobs,archive/'native')
        raise SystemExit(int(any(r['exit'] for r in result['results'])))


if __name__=='__main__':
    main()

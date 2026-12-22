"""Metadata and synthetic-only regression for the generic A101 adapter."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import wave_adapter as wa


def reject(action):
    try:
        action()
    except (AssertionError, ValueError):
        return True
    raise AssertionError('invalid binding was accepted')


def pin_json(path,value):
    raw=json.dumps(value,sort_keys=True).encode()
    path.write_bytes(raw)
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def thin_inputs():
    src=wa.A98/'verify_wave.py'
    body,_=wa.read(src,'dfef5800235b86ebe74acebcc2aff547cac0cf84c18d9e115eefafbaa491395e')
    sys.path.insert(0,str(wa.A98))
    ns={'__file__':str(src),'__name__':'_a101_replay_frozen_a98_regression'}
    exec(compile(body,str(src),'exec'),ns)
    ns['HERE']=wa.HERE
    _,r=wa.common()
    import artificial_fixture as fixture
    rx=r.Inputs()
    r.pa.set_cpu_count(2)
    r.pa.set_io_thread_count(2)
    _,carrier,projection,_,_,rich=r.frozen_context(rx)
    engine=r.calculation_engine(rx,r.CALC_ART)
    (wa.HERE/'synthetic').mkdir()
    seen=[]
    from os import PathLike,fsdecode
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,PathLike)):
            return
        p=Path(fsdecode(args[0])).absolute()
        if p.suffix in {'.parquet','.csv','.zip','.gz'}:
            assert p.is_relative_to(wa.HERE/'synthetic'),p
            seen.append(str(p))
    sys.addaudithook(audit)
    results=[ns['verify_bucket'](r,fixture,rx,carrier,projection,rich,engine,b,y)
             for b,y in ((1,2019),(2,2020))]
    return results, len(seen)


def bind_and_schedule(wave,wave_pin):
    with TemporaryDirectory(dir=wa.HERE) as temp:
        fake=Path(temp)
        ready={}
        qa={}
        releases=[]
        for b in (1,2):
            d=fake/f'bucket{b}'
            d.mkdir()
            ready[str(b)]=pin_json(d/'EXPECTED_READY.json',{'owner':b,'fixture_only':True})
            qa[str(b)]=pin_json(d/'input_quality.json',{'owner':b,'fixture_only':True})
        for j in wave['ordered_jobs'][:4]:
            b,y=j['bucket'],j['year']
            item=pin_json(fake/f'release_{j["job_id"]}.json',dict(j['release_template'],
                real_factor_execution_released=True,independent_expectations_sha256=ready[str(b)]['sha256'],
                independent_input_acceptance_sha256=qa[str(b)]['sha256'],
                independent_expectations_path=ready[str(b)]['path'],
                independent_numeric_samples=j['oracle_anchor_count'],stop_before_efficacy=True,efficacy_started=False))
            releases.append(dict(item,bucket=b,year=y,keys=j['expected_keys']))
        index=dict(status='A101_EXACT_WAVE_JOBS_RELEASED',max_parallel_processes=2,baseline_A92_unchanged=True,
                   effect_authorized=False,wave_plan=wave_pin,wave_config=wave['config'],
                   releases=releases,bucket_independent_expected_ready=ready,bucket_independent_input_acceptance=qa)
        def checked(content):
            p=pin_json(fake/'index.json',content)
            return wa.read_releases(Path(p['path']),p['sha256'])[1]
        with patch.object(wa,'CTL',fake):
            jobs=checked(index)
            assert [x['year'] for x in jobs]==['01_2010','02_2010','01_2011','02_2011']
            assert reject(lambda:checked(dict(index,releases=releases+[releases[0]])))
            assert reject(lambda:checked(dict(index,effect_authorized=True)))
            assert reject(lambda:checked(dict(index,bucket_independent_expected_ready={'1':ready['2'],'2':ready['1']})))
            assert [j['year'] for j in checked(dict(index,releases=[releases[0]],
                bucket_independent_expected_ready={'1':ready['1']},
                bucket_independent_input_acceptance={'1':qa['1']}))]==['01_2010']
    for j in jobs:
        j['argv']=[sys.executable,'-c',f"import time; print({j['year']!r},flush=True); time.sleep(.035)"]
        j['cwd']=str(wa.HERE)
    res=wa.scheduler()(jobs,wa.HERE/'synthetic'/'scheduler_logs')
    assert res['max_concurrent_children']==2 and res['automatic_retries']==0 and len(res['results'])==4
    assert all(x['exit']==0 for x in res['results'])
    return dict(max_native_pty=2,successful_jobs=[x['year'] for x in res['results']],
        duplicate_rejected=True,wrong_bucket_expected_pin_rejected=True,effect_requested_rejected=True,
        scoped_subset_keeps_authorized_job_only=True)


def main():
    owned,axes=wa.frozen_schedule()
    assert len(owned)==60 and len(axes)==960
    p=wa.HERE/'waves/b01_b02_2010_2025/wave_plan.json'
    data=p.read_bytes()
    wave=json.loads(data)
    ref=dict(path=str(p),bytes=len(data),sha256=sha256(data).hexdigest())
    assert (wave['expected_keys'],wave['oracle_sample_keys'],len(wave['ordered_jobs']))==(1000339,46848,32)
    config=dict(status='A101_EXACT_WAVE_PLANNING_SCOPE',wave_id='fixture_27_30',
                buckets=[27,30],years=[2024,2025],A97_schedule_sha256=wa.SCHEDULE_SHA,
                explicit_local_overlay_hold_candidates={'27_2024':[641563],'30_2025':[641950]})
    assert wa.validate_config(config,axes)[1:]==([27,30],[2024,2025])
    assert reject(lambda:wa.validate_config(dict(config,explicit_local_overlay_hold_candidates={'27_2024':[641950]}),axes))
    assert reject(lambda:wa.validate_config(dict(config,buckets=[0,30]),axes))
    fixtures,opens=thin_inputs()
    bound=bind_and_schedule(wave,ref)
    report=wa.save(wa.HERE/'verification.json',dict(status='PASS_METADATA_AND_ARTIFICIAL_ONLY',scope_buckets=60,
        total_bucket_years=960,overlay_routing_signed_pairs=4,explicit_overlay_ids_exact=True,
        accidental_completed_bucket_rejected=True,fixtures=fixtures,synthetic_open_events=opens,
        dispatcher=bound,real_prepared_body_opens=0,actual_factor_calls=0,effect_calls=0))
    print(json.dumps(report,ensure_ascii=False))


if __name__=='__main__':
    main()

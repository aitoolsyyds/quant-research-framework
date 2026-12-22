"""A clean-room control and PTY fixture. It cannot open any quote or oracle payload."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json
import os
import resource
import sys
import time

import wave_run as w

AXIS = w.NUM / 'A_正式月度61网格与列式原型_v66/eligibility_axes.npz'
PLAN_ROOT = w.HERE / 'waves/b03_b04_2010_2025'
A103 = w.CTL / 'A103月度61桶01与02全16年实际演算放行索引_v1.json'
A103_SHA = '8d8961148e03643afa2a044b5e36ffacb8a873039ac48d2d1557d1e8e34c4789'
FORBIDDEN = {'.parquet', '.arrow', '.csv', '.zip', '.gz', '.npz'}
COUNTS = {'metadata_opens': 0, 'authorized_qualification_axis_opens': 0, 'forbidden_body_attempts': 0}


def audit(event, args):
    if event != 'open' or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    p = Path(os.fsdecode(args[0]))
    if p == AXIS:
        COUNTS['authorized_qualification_axis_opens'] += 1
    elif p.suffix in FORBIDDEN or p.name == 'dependency_windows.json':
        COUNTS['forbidden_body_attempts'] += 1
        raise AssertionError(('FIXTURE_DISALLOWS_PAYLOAD', str(p)))
    elif p.suffix in {'.json', '.py', '.md'}:
        COUNTS['metadata_opens'] += 1


def rejects(label, action, checks):
    try:
        action()
    except (AssertionError, KeyError, OSError, ValueError) as error:
        checks[label] = {'rejected': type(error).__name__, 'reason': str(error)[:300]}
    else:
        raise AssertionError(f'Invalid input accepted: {label}')


def ready_fixture(temp, wave, bucket, contracts):
    home = temp / f'bucket_{bucket:02d}'
    expected = home / 'expected_v1'
    verified = home / 'verified_input_v1'
    expected.mkdir(parents=True)
    verified.mkdir()
    ref = wave['oracle_metadata_by_bucket'][str(bucket)]
    authority = w.read_ref(ref)
    jobs = [j for j in wave['ordered_jobs'] if j['bucket'] == bucket]
    source = jobs[0]['release_template']['prepared_manifest']
    scope_years, ready_years = {}, {}
    for j in jobs:
        y = str(j['year'])
        row = dict(full_keys=j['expected_keys'], full_key_sha256=j['expected_key_sha256'],
                   sample_keys=j['oracle_anchor_count'], sample_key_sha256=j['oracle_anchor_sha256'])
        scope_years[y] = row
        ready_years[y] = {k: v for k, v in row.items() if k != 'sample_key_sha256'} | dict(
            sample_keys_sha256=row['sample_key_sha256'], states={'SOURCE_NULL': row['sample_keys']})
    count = sum(y['sample_keys'] for y in scope_years.values())
    refs = authority['base_readset']['public_reference_pins']
    scope = w.save(home / 'prespecified_scope.json', dict(status='A97_PREQUOTE_SCOPE_LOCKED',
                   bucket=bucket, source_readset=ref, base_input_manifest=source, independent_samples=count,
                   full_structure_keys=sum(y['full_keys'] for y in scope_years.values()),
                   years=scope_years, sources=sorted(contracts), labels_or_effects=0, public_reference_pins=refs))
    release = w.save(temp / f'oracle_release_{bucket}.json', dict(
        status='RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE', scope=scope, bucket=bucket,
        effects=False, original_source_opens=False, production_result_opens=False))
    common = dict(scope=scope, release_sha256=release['sha256'], effects=False,
                  original_source_opens=0, production_result_opens=0, test_fixture_only=True)
    checkpoints = {name: r | {'path': str(verified / name)} for name, r in refs.items()}
    inp = w.save(verified / 'input_receipt.json', common | dict(status='PASS_INPUT_ONLY',
                 full_schema_fields=37, D75_manifest_sha256=source['sha256'], public_reference_checkpoints=checkpoints))
    oracle_fields = {sid: dict(unit=c['output_unit'], parameters=c['parameters'], project_version=c['project_version'],
                    source_version=c['source_version'], input_fields=c['input_role_units']) for sid, c in contracts.items()}
    oracle = w.save(expected / 'oracle_receipt.json', common | dict(status='INDEPENDENT_EXPECTATIONS_COMPUTED',
                    keys=count, source_contracts=oracle_fields, fixed_tolerance={'abs':1e-12, 'rel':1e-10}))
    back = w.save(expected / 'readback_receipt.json', common | dict(
                  status='PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES', keys=count,
                  states_by_year={y: row['states'] for y, row in ready_years.items()}))
    virtual_bodies=[]
    for path in (verified/'sample_prefix.parquet',expected/'expected_rows.jsonl.gz',
                 expected/'dependency_nodes.jsonl.gz'):
        os.link(back['path'],path)
        virtual_bodies.append(back|{'path':str(path)})
    ready = w.save(home / 'EXPECTED_READY.json', common | dict(status='EXPECTED_READY',
                   bucket=bucket, independent_samples=count, pending_overlay_years=[], years=ready_years,
                   readback=back, files=[scope, inp, oracle, back, *checkpoints.values(), *virtual_bodies]))
    return ready, inp, release, jobs


def write_index(temp, wave, evidence, policy):
    releases = []
    for job in wave['ordered_jobs']:
        b, y = job['bucket'], job['year']
        oracle, inp, _, _ = evidence[b]
        release = job['release_template'] | dict(real_factor_execution_released=True,
                   independent_expectations_sha256=oracle['sha256'], independent_expectations_path=oracle['path'],
                   independent_input_acceptance_sha256=inp['sha256'], independent_numeric_samples=job['oracle_anchor_count'],
                   stop_before_efficacy=True, efficacy_started=False)
        r = w.save(temp / f'release_{b}_{y}.json', release)
        releases.append(r | dict(bucket=b, year=y, keys=job['expected_keys']))
    values = dict(status='A101_EXACT_WAVE_JOBS_RELEASED', wave_contract=w.CONTRACT, archive='public_a104_fixture',
                baseline_A92_unchanged=True, max_parallel_processes=2, effect_authorized=False,
                A104_manifest=w.pin(w.HERE / 'code_manifest.json'),
                wave_plan=w.pin(PLAN_ROOT / 'wave_plan.json'), wave_plan_manifest=w.pin(PLAN_ROOT / 'plan_manifest.json'),
                wave_config=wave['config'], releases=releases,
                keys=wave['expected_keys'], samples=wave['oracle_sample_keys'], comparison=policy)
    for field, i in (('bucket_independent_expected_ready',0),('bucket_independent_input_acceptance',1),
                     ('bucket_independent_oracle_release',2)):
        values[field] = {str(b): r[i] for b,r in evidence.items()}
    return w.save(temp / 'fixture_index.json', values), values


def model_and_plan(adapter, wave, axes, contracts):
    _, runner = adapter.common()
    engine = runner.calculation_engine(runner.Inputs(), runner.CALC_ART)
    assert len(contracts) == len(engine.catalog) == 61 and contracts.keys() == engine.catalog.keys()
    for sid, c in contracts.items():
        original = engine.catalog[sid]
        assert (c['output_unit'], c['source_version'], c['project_version'], c['parameters'], c['raw_kind']) == (
                original['unit'], original['source_version'], original['project_version'], original['parameters'], 'float64')
    yearly = {}
    for j in wave['ordered_jobs']:
        b,y = j['bucket'],j['year']
        assert j['expected_keys'] == axes[b,y]['expected_keys']
        p = w.read_ref(j['release_template']['batch_plan'])
        w.verify_plan_controls(p,j,contracts)
        assert set(p['exact_scope']['scheduled_clocks']) == set(p['exact_scope']['months'])
        assert j['oracle_anchor_count'] == 1464
        assert not j['overlay_keys']
        yearly[j['job_id']] = dict(keys=j['expected_keys'], key_sha256=j['expected_key_sha256'],
                                     independent_samples=j['oracle_anchor_count'], sample_sha256=j['oracle_anchor_sha256'],
                                     microbatches=j['microbatches'])
    return dict(source_count=61, engine=engine.bindings, runner=runner.PROFILE, jobs=yearly)


def actual_previous_metadata(wave, contracts):
    """Compatibility on an existing READY schema; never open previous answers."""
    index = w.doc(A103, A103_SHA)
    wave_old = w.read_ref(index['wave_plan'])
    out = {}
    for b in (1,2):
        ready = index['bucket_independent_expected_ready'][str(b)]
        inp = index['bucket_independent_input_acceptance'][str(b)]
        rel = w.pin(w.CTL / f'B106月度61桶{b:02d}全16年事前独立预期实际准备放行_v1.json')
        jobs = [j for j in wave_old['ordered_jobs'] if j['bucket']==b]
        out[str(b)] = w.expectation(ready,inp,rel,wave_old['oracle_metadata_by_bucket'][str(b)],jobs,contracts)
    return out


def synthetic_dispatch(temp, old, adapter, wave, root, policy, checks):
    out, stage = temp/'owned_output', temp/'stage'
    out.mkdir()
    stage.mkdir()
    exits, jobs, plans, results, published = {}, [], {}, {}, []
    for j, code in zip(wave['ordered_jobs'][:4], (0,1,0,0), strict=True):
        label, bucket, year = j['job_id'], j['bucket'], j['year']
        own = temp / f'run_{label}'
        data = own / 'baseline/H1_01'
        data.mkdir(parents=True)
        pd = w.save(temp / f'part_plan_{label}.json', {'phase_keys':{'H1':{'microbatches':[
                dict(sequence=1, keys=1, native_ids=[3], expected_canonical_key_sha256='1'*64)]}}})
        cache = dict(path=str(temp / 'virtual_prepared_manifest.json'), bytes=2, sha256='2'*64)
        rel = w.save(temp / f'dispatch_release_{label}.json', dict(run_path=str(own), batch_plan=pd,
                            prepared_manifest=cache, independent_expectations_sha256='3'*64))
        job = dict(year=label,bucket=bucket,calendar_year=year,release=rel['path'],release_sha256=rel['sha256'],
                   cwd=str(temp),env={},argv=[sys.executable,'-B','-c',
                       f'import time,sys; print({label!r},flush=True); time.sleep(.1); sys.exit({code})'])
        names={'facts','dictionaries','atoms','paths','derived','graphs','states'}
        files={name:dict(path=str(data/f'{name}.parquet'),bytes=1,sha256='4'*64) for name in names}
        coords=[dict(path=str(own/'native_coordinates/3.parquet'),bytes=1,sha256='5'*64)]
        commit=w.save(data/'commit.json',dict(part='H1_01', identity=f'fixture_{label}',
                      result_origin='REAL', complete_wire_match=True, keys=1, key_sha256='1'*64,
                      files=files, coordinate_pins=coords))
        runs=dict(bucket=bucket,year=year,job_id=label,native_exit=code,exact_planned_keys=code==0,
                  actual_keys=1,expected_keys=1,key_sha256='1'*64,states={'SOURCE_NULL':1},
                  plan=pd, release=rel, prepared_input=cache, run_path=str(own), identity=f'fixture_{label}',
                  commits=[dict(part='H1_01',commit=commit,keys=1,key_sha256='1'*64)],
                  output_pins=[commit,*files.values(),*coords])
        # Numeric product paths above are declarative artificial metadata only.
        assert not any(Path(f['path']).exists() for f in (*files.values(),*coords))
        exits[label]=code
        jobs.append(job)
        plans[label]=dict(job_id=label,expected_keys=1,expected_key_sha256='1'*64)
        results[label]=runs
    dispatch = adapter.scheduler()(jobs, stage/'native')
    assert dispatch['max_concurrent_children']==2 and dispatch['automatic_retries']==0
    assert {x['year']:x['exit'] for x in dispatch['results']}==exits
    for child in dispatch['results']:
        k=child['year']
        results[k].update(pid=child['pid'],pty=child['pty'],
            native_scheduler_receipt=w.pin(stage/'native'/f'exit_{k}.json'))

    class Collector:
        @staticmethod
        def support(_):
            def collect(job):
                published.append(job['year'])
                return results[job['year']]
            return dict(collect=collect, envelope=lambda x:x)
        @staticmethod
        def verify_early(_,plan,result):
            assert plan['job_id']==result['job_id']
            return []

    fake_wave = {'ordered_jobs':list(plans.values())}
    binding = dict(index=root,comparison=policy,jobs=jobs)
    p = w.save(out/'preflight.json',binding)
    w.save(stage/'execution_binding.json',binding)
    w.save(out/'outer_start.json',dict(phase_archive=str(stage),preflight=p,pid=os.getpid()))
    w.save(out/'outer_exit.json',dict(native_exit=1))
    with patch.object(w,'validate_controls',return_value=(root,{},fake_wave,None,{},policy)), \
         patch.object(w,'locations',return_value=(out,stage)), \
         patch.object(w.subprocess,'Popen',side_effect=AssertionError('Recovery must not launch')):
        assert w.recover_publication(old,adapter,Collector,None,None)==1
        assert set(published)==set(exits)
        prior={p:w.pin(p) for p in out.glob('job_*/*.json')}
        assert w.recover_publication(old,adapter,Collector,None,None)==1
        assert len(published)==4 and all(w.pin(p)==r for p,r in prior.items())
    assert len(list(out.glob('job_*/comparison_ticket.json')))==3
    for j in jobs:
        label=j['year']
        folder=out/f'job_{label}'
        ticket=folder/'comparison_ticket.json'
        if exits[label]:
            assert not ticket.exists() and json.loads((folder/'RESULT_READY.json').read_bytes())['status']=='NATIVE_FAILURE_PREFIX_RETAINED'
            rejects('failed_year_never_sends_ticket',lambda:w.annual_ticket(root,policy,j,plans[label],out,stage),checks)
        else:
            ticket_value=json.loads(ticket.read_bytes())
            assert ticket_value['production_release_index']==root and ticket_value['years'][0]['job_id']==label
            assert ticket_value['commits']==[results[label]['commits'][0]['commit']]
    j=jobs[0]
    rejects('other_year_commit_cannot_enter_ticket',lambda:w.annual_ticket(root,policy,j,
            plans[j['year']] | dict(expected_key_sha256='8'*64),out,stage),checks)
    commit=Path(results[j['year']]['commits'][0]['commit']['path'])
    commit.write_bytes(commit.read_bytes()+b' ')
    rejects('changed_commit_rejected_from_ticket',lambda:w.annual_ticket(root,policy,j,
            plans[j['year']],out,stage),checks)
    return {'children':dispatch['results'],'max_parallel':2,'automatic_retries':0,
            'recovery_changed_original_annual_artifacts':0,'recovery_started_processes':0,
            'comparison_tickets':3,'failed_prefixes':1}


def main():
    sys.addaudithook(audit)
    checks={}
    old, adapter, _ = w.components()
    _, axes = adapter.frozen_schedule()
    wave = json.loads((PLAN_ROOT/'wave_plan.json').read_bytes())
    contracts = w.source_contract()
    model = model_and_plan(adapter,wave,axes,contracts)
    previous = actual_previous_metadata(wave,contracts)
    policy = dict(mode='SERIAL_AFTER_COMPLETE_YEAR',max_parallel=1,efficacy=False,
                  comparator=w.pin(w.NUM/'B_MONTH61后续60桶通用结果比较准备_v108/compare.py'))
    with TemporaryDirectory(dir=w.HERE,prefix='public_fixture_') as td:
        t = Path(td)
        evidence = {b:ready_fixture(t,wave,b,contracts) for b in (3,4)}
        root, value = write_index(t,wave,evidence,policy)
        with patch.object(w,'CTL',t), patch.object(adapter,'CTL',t):
            args = (adapter,Path(root['path']),root['sha256'])
            root_pin, bound, planned, plan_root, prepared, comparator = w.validate_controls(*args)
            jobs = w.fresh_jobs(*args,plan_root,planned)
            assert len(jobs)==32 and prepared['3']['sample_keys']==prepared['4']['sample_keys']==23424
            assert comparator==policy and bound==value and plan_root==PLAN_ROOT
            issues = dict(outside_eligibility_root=(Path(root['path']).parent.parent / Path(root['path']).name,root['sha256']))
            rejects('index_wrong_hash',lambda:w.validate_controls(adapter,Path(root['path']),'0'*64),checks)
            for name, (p,h) in issues.items():
                rejects(name,lambda:w.validate_controls(adapter,p,h),checks)
            cross = evidence[4][0]
            rejects('cross_bucket_ready',lambda:w.expectation(cross,evidence[3][1],evidence[3][2],
                    wave['oracle_metadata_by_bucket']['3'],evidence[3][3],contracts),checks)
            dup=value | {'releases':value['releases']+[value['releases'][0]]}
            rejects('duplicate_annual_release',lambda:w.exact_jobs(dup,wave,axes),checks)
            missing=value | {'releases':value['releases'][1:]}
            rejects('incomplete_approved_wave',lambda:w.exact_jobs(missing,wave,axes),checks)
            wrong=deepcopy(wave)
            target=wrong['ordered_jobs'][0]
            target.update(bucket=27,year=2024,job_id='27_2024',overlay_keys=axes[27,2024]['overlay_keys'])
            rejects('overlay_year_not_ordinary_base',lambda:w.exact_jobs(value,wrong,axes),checks)
            record=evidence[3][0]
            ro=w.read_ref(record)
            ro['years']['2010']['sample_keys_sha256']='f'*64
            altered=Path(record['path'])
            altered.write_text(json.dumps(ro,ensure_ascii=False))
            rejects('changed_sample_axis_with_new_ready_pin',lambda:w.expectation(w.pin(altered),evidence[3][1],evidence[3][2],
                    wave['oracle_metadata_by_bucket']['3'],evidence[3][3],contracts),checks)
            altered.write_bytes(json.dumps(ro|{'years':{**ro['years'],'2010':ro['years']['2010']|{'sample_keys_sha256':evidence[3][3][0]['oracle_anchor_sha256']}}},
                                     ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()+b'\n')
            assert w.pin(altered)==record
            missing_body=altered.parent/'expected_v1/dependency_nodes.jsonl.gz'
            scratch=missing_body.with_suffix('.hidden')
            missing_body.rename(scratch)
            rejects('ready_receipt_does_not_replace_missing_member',lambda:w.expectation(record,
                    evidence[3][1],evidence[3][2],wave['oracle_metadata_by_bucket']['3'],
                    evidence[3][3],contracts),checks)
            scratch.rename(missing_body)
            sample_job=wave['ordered_jobs'][0]
            p=w.read_ref(sample_job['release_template']['batch_plan'])
            m=next(iter(p['exact_scope']['scheduled_clocks']))
            p['exact_scope']['scheduled_clocks'][m]['signal_available_at']=p['exact_scope']['scheduled_clocks'][m]['observation_ready_at']
            rejects('same_date_not_same_asof_clock',lambda:w.verify_plan_controls(p,sample_job,contracts),checks)
            rejects('effect_or_parallel_comparator_scope',lambda:w.policy({'comparison':policy|{'max_parallel':2}}),checks)
            owned_out=t/'already_started'
            owned_out.mkdir()
            with patch.object(w,'locations',return_value=(owned_out,t/'stage')), \
                 patch.object(w.subprocess,'Popen',side_effect=AssertionError('Duplicate must not launch')):
                rejects('duplicate_wave_has_no_automatic_restart',lambda:w.run(old,adapter,None,Path(root['path']),root['sha256']),checks)
            actual=synthetic_dispatch(t,old,adapter,wave,root_pin,policy,checks)
    assert COUNTS['forbidden_body_attempts']==0 and len(checks)>=11
    outcome=w.save(w.HERE/'verification.json',dict(status='PASS_PUBLIC_CONTROL_AND_ARTIFICIAL_PTY_ONLY',
        model=model, prior_schema_compatibility=previous, checks=checks, synthetic_native=actual,
        observed_io=COUNTS,pid=os.getpid(),peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        actual_formula_calls=0,real_market_cache_opens=0,independent_numeric_output_opens=0,
        effects=0))
    print(json.dumps({'verification':outcome,'pid':os.getpid(),'negative_checks':len(checks),
          'planned_years':len(model['jobs']),'actual_formula_calls':0},ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()

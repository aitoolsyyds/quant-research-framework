"""Replay the frozen full checker for the original 2010 bucket 37 output."""
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from types import FunctionType
from zoneinfo import ZoneInfo

from replay_segment import HERE, PROJECT, GOAL, FACTOR, save

OLD = GOAL / 'cross26_bucket37_production_v1'
OUTPUT = OLD / 'outputs/bucket_37'
PIPE = FACTOR / '本地自动流水线_2026-12-03/other39_cross26'
STREAM = GOAL / 'cross26_check_stream_v3'
TASK = 'cross26.37.2010'
ATTEMPT = HERE / 'replay_2010_bucket37'
NATIVE = OLD / 'native' / TASK

sys.path.insert(0, str(OLD))
import scope_execution as frozen

assert Path(frozen.__file__) == OLD / 'scope_execution.py'
pin, checked = frozen.pin, frozen.checked


def read(path):
    return json.loads(path.read_bytes())


def referenced(ref):
    path = checked(ref)
    assert path.resolve() == path
    return read(path)


def native_receipt(folder, phase, expected_argv):
    launch_ref = pin(folder / (phase + '.launch.json'))
    exit_ref = pin(folder / (phase + '.exit.json'))
    launch, exit = referenced(launch_ref), referenced(exit_ref)
    assert launch['argv'] == expected_argv and launch['rss_cap'] == 1 << 30
    assert exit['source'] == 'OWN_SUBPROCESS_WAIT' and exit['reason'] is None
    assert type(exit['native_exit']) is int and exit['native_exit'] == 0
    assert exit['pid'] == launch['pid'] and exit['identity'] == launch['identity']
    assert 0 < exit['peak_sampled_rss'] <= launch['rss_cap']
    log = folder / (phase + '.log')
    return dict(launch=launch_ref, exit=exit_ref, log=pin(log))


def verify_inputs():
    release = pin(OLD / 'RELEASE.json')
    for ref in referenced(release)['pins']:
        checked(ref)
    job = read(OLD / 'JOB.json')
    request, gold, root = (referenced(job[key]) for key in ('request', 'gold', 'root_input'))
    assert job['bucket'] == 37 and job['keys'] == 257582
    assert request['scope']['bucket'] == 37 and request['scope']['year'] == '2010'
    assert gold['scope'] == request['scope'] and gold['request'] == job['request']
    assert root['status'] == 'ROOT_ADOPTED_REAL_SUPPLEMENT_AND338_INDEPENDENT_STATE_EXPECTATIONS_INPUT_ONLY'
    assert root['expected'] == job['gold']
    for ref in root['native_exits'].values():
        exit = referenced(ref)
        assert exit['source'] == 'OWN_SUBPROCESS_WAIT' and exit['native_exit'] == 0 and exit['reason'] is None

    method_ref = pin(OUTPUT / 'CHECK_METHOD.json')
    method = referenced(method_ref)
    ready = referenced(method['production_ready'])
    assert method['production_ready'] == pin(OUTPUT / 'RESULT_READY.json')
    assert method['checker_receipt'] == pin(OUTPUT / 'CHECK_RECEIPT.json')
    assert method['original_checker'] == pin(PIPE / 'check.py')
    assert method['stream_reader'] == pin(STREAM / 'stream_trace.py')
    assert method['status'] == 'EXACT_ORIGINAL_PRODUCER_AND_STREAM_FULL_COMPARE_RETURNED'
    assert method['keys'] == ready['keys'] == job['keys'] and method['scope'] == request['scope']
    assert method['samples'] == gold['sample_count'] == 338
    assert method['states'] == ready['states'] == {'HELD': 257582}
    assert method['budget'] == dict(output_bytes=256 << 20, rss_bytes=1 << 30, threads=2, endpoint_block=8)
    assert not method['all_keys_independent_arithmetic'] and not method['formal_posted']
    assert ready['request'] == job['request'] and ready['origin'] == 'REAL' and ready['sources'] == 26
    assert ready['shared_manifest'] == root['source_qa']['capsule'] == pin(Path(job['shared_market']) / 'INPUT_READY.json')
    assert referenced(ready['shared_manifest'])['request'] == job['request']

    initial_argv = [str(PROJECT / '.venv-qlib/bin/python'), '-B', '-u', str(OLD / 'recover.py')]
    native = {phase: native_receipt(NATIVE, phase, initial_argv + [phase, TASK])
              for phase in ('compute', 'check')}
    assert method['compute_exit'] == native['compute']['exit']
    assert ready['native_pid'] == referenced(native['compute']['exit'])['pid']

    members = ready['files']
    assert len(members) == 64 and sum(ref['bytes'] for ref in members) < method['budget']['output_bytes']
    wanted = [name for offset in range(0, 252, 8)
              for name in (f'part{offset:03d}.jsonl.gz', f'ranks{offset:03d}.json.gz')]
    assert [Path(ref['path']).name for ref in members] == wanted
    for ref in members:
        assert checked(ref).parent == OUTPUT

    cases = gold['values']
    assert len({tuple(witness['key']) for witness in cases}) == len(cases) == 338
    assert all(case['state'] == 'HELD' and case['raw'] is case['exact'] is None for case in cases)
    return job, request, gold, root, dict(
        run_release=release, method=method_ref, old_native=native,
        original_receipt=method['checker_receipt'], production_ready=method['production_ready'],
        members=members, key_sha256=ready['key_sha256']
    )


def check():
    job, _, _, _, evidence = verify_inputs()
    sys.path[:0] = [str(PIPE), str(STREAM)]
    import check as original
    import check_entry
    import stream_trace
    assert Path(original.__file__) == PIPE / 'check.py'
    assert Path(check_entry.__file__) == STREAM / 'check_entry.py'
    assert Path(stream_trace.__file__) == STREAM / 'stream_trace.py'
    source = check_entry.source_function((PIPE / 'check.py').read_text())
    namespace = vars(original) | {'STREAM_TRACE': lambda ref, cap: stream_trace.stream_trace(ref, cap, original.read)}
    exec(compile(source, str(PIPE / 'check.py') + ':frozen_stream_compare', 'exec'), namespace)
    result = namespace['compare'](job['request'], job['gold'], OUTPUT, ATTEMPT / 'CHECK_RECEIPT.json')
    assert result == evidence['original_receipt'] | {'path': result['path']}
    print(json.dumps(result, ensure_ascii=False))


def supervise():
    from replay_segment import binding
    factory = binding.C.supervisor_factory
    ATTEMPT.mkdir()
    supervisor = FunctionType(factory.__code__, factory.__globals__ | {'H': ATTEMPT})(
        GOAL / 'fiscal_partial_recovery/supervise.py'
    )
    for name in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS',
                 'VECLIB_MAXIMUM_THREADS', 'NUMEXPR_NUM_THREADS', 'ARROW_NUM_THREADS'):
        os.environ[name] = '2'
    argv = [str(PROJECT / '.venv-qlib/bin/python'), '-B', '-u', str(Path(__file__).resolve()), 'check']
    supervisor.EXACT_ARGV = argv
    supervisor.phase(TASK, 'check')

    job, request, gold, root, evidence = verify_inputs()
    replay = native_receipt(ATTEMPT / 'native' / TASK, 'check', argv)
    new_ref = pin(ATTEMPT / 'CHECK_RECEIPT.json')
    assert new_ref == evidence['original_receipt'] | {'path': new_ref['path']}
    result = referenced(new_ref)
    assert result['complete'] and result['status'] == 'passed' and result['differences'] == 0
    assert result['full_keys'] == 257582 and result['independent_samples'] == 338 and result['states'] == {'HELD': 257582}
    sample_ref = ATTEMPT / 'FIXED_CASES.json'
    save(sample_ref, [dict(key=case['key'], state=case['state'], held_reasons=case['held_reasons'])
                      for case in gold['values']])
    save(ATTEMPT / 'REPLAY.json', dict(
        status='FULL_ORIGINAL_SCOPE_CHECK_REPLAY_PASSED_PENDING_MODERATOR',
        at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(), task=TASK, scope=request['scope'],
        keys=result['full_keys'], states=result['states'], prespecified_state_samples=result['independent_samples'],
        finite_arithmetic_sample_cases=0, accepted_usable_factor_definitions=0,
        all_keys_independent_arithmetic=False, full_reference_pool_confirmed=False, efficacy_authorized=False,
        request=job['request'], gold=job['gold'], prior_input_acceptance=job['root_input'],
        checked_manifest=root['source_qa']['capsule'], fixed_cases=pin(sample_ref),
        native_replay=replay, replay_receipt=new_ref, replay_result=result, original=evidence,
        producer_runs=0, formal_writes=0
    ))


if __name__ == '__main__':
    assert sys.argv[1:] in (['supervise'], ['check'])
    if sys.argv[1] == 'check':
        check()
    else:
        supervise()

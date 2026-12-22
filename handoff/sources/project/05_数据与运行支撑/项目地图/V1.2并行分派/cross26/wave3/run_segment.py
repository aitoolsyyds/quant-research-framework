"""Wait for the exact earlier scopes, then supervise the frozen Cross26 segment."""
import fcntl
from functools import partial
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import FunctionType, SimpleNamespace

from prepare import (
    GOAL, HERE, LOCK, OUT, PROGRAM, SCOPE, TASK, doc, now, observe, pin, read, referenced, save,
    segment_invocation,
)
from prepare_2016 import binding
from receipts import program_contract

PREP = HERE / 'SEGMENT_PREFLIGHT.json'
RELEASE = GOAL / 'fiscal_partial_recovery/supervise.py'
NATIVE = HERE / 'native' / TASK


def activity(event, **fields):
    with (HERE / 'ACTIVITY.jsonl').open('a', encoding='utf8') as handle:
        handle.write(json.dumps(dict(at=now(), event=event, **fields), ensure_ascii=False) + '\n')
        handle.flush()
        os.fsync(handle.fileno())


def native_binding(descriptor):
    factory = binding.C.supervisor_factory
    selected_factory = FunctionType(factory.__code__, factory.__globals__ | {'H': HERE})
    supervisor = selected_factory(RELEASE)
    # Inherit the same open file description so a dying parent cannot free the lease
    # while either of its actual native children still holds it.
    supervisor.subprocess = SimpleNamespace(
        Popen=partial(subprocess.Popen, pass_fds=(descriptor,)),
        TimeoutExpired=subprocess.TimeoutExpired,
    )
    return supervisor


def run_under_lease(lease, predecessors):
    plan_ref = pin(PREP)
    preflight = referenced(plan_ref)
    plan = doc(preflight['plan'])
    assert plan['execution_invocation']['target'] == str(OUT / 'output')
    assert not NATIVE.exists() and not (OUT / 'output').exists()
    assert not (OUT / 'validation_output').exists()
    argv = segment_invocation(plan, preflight['plan'])
    assert argv == preflight['argv']
    st = os.fstat(lease.fileno())
    assert [st.st_dev, st.st_ino] == [predecessors['existing_lease'][key] for key in ('device', 'inode')]
    latest = observe()
    assert latest['ready_to_try_existing_lease'], 'Predecessors changed after lock admission'
    supervisor = native_binding(lease.fileno())
    supervisor.EXACT_ARGV = argv
    for name in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS',
                 'VECLIB_MAXIMUM_THREADS', 'NUMEXPR_NUM_THREADS', 'ARROW_NUM_THREADS'):
        os.environ[name] = '2'
    acquire = HERE / 'LOCK_ACQUIRED.json'
    save(acquire, dict(at=now(), scope=TASK, pid=os.getpid(), identity=supervisor.process_identity(os.getpid()),
                       path=str(LOCK), device=st.st_dev, inode=st.st_ino, descriptor=lease.fileno(),
                       predecessor_evidence=latest, program=pin(Path(__file__).resolve()), preflight=plan_ref,
                       child_inherits_lease=True))
    activity('SHARED_HEAVY_ACQUIRED', receipt=pin(acquire))
    supervisor.phase(TASK, 'compute')
    compute_launch, compute_exit = (pin(NATIVE / f'compute.{kind}.json') for kind in ('launch', 'exit'))
    ready = doc(pin(OUT / 'output/SEGMENT_READY.json'))
    assert ready['keys'] == preflight['frozen_expected_keys'] == 15808
    assert ready['states'] == {'HELD': 15808} and ready['offsets'] == [16, 24]

    admission = read(HERE.parent / 'wave2/QUEUE_ADMISSION_2016_B00.json')
    queue = doc(admission['isolated_queue'])
    first, second = queue['jobs'][:2]
    old = read(Path(first['directory']) / 'COMPLETED.json')['validated_group']
    previous = binding.C.validated_job(queue, first, old)
    from execution import full_scope_output_budget
    budget = full_scope_output_budget(doc(plan['request']), previous['pairs'] + ready['files'])
    assert first['offsets'] == [0, 8] and not set(first['offsets']) & set(second['offsets'])
    job = second | {'directory': str(OUT), 'plan': preflight['plan']}
    validation_ref, check_argv = binding.C.make_validation(job, compute_launch, compute_exit)
    assert check_argv == program_contract(doc(validation_ref), validation_ref)
    supervisor.EXACT_ARGV = check_argv
    supervisor.phase(TASK, 'check')
    proof_ref = pin(OUT / 'validation_output/PAIR_VALIDATION.json')
    evidence = dict(proof=proof_ref, validation_plan=validation_ref, expected_validation_argv=check_argv,
                    check_launch=pin(NATIVE / 'check.launch.json'), check_exit=pin(NATIVE / 'check.exit.json'))
    proof = binding.C.validated_job(queue, job, evidence)
    receipt = doc(proof['partial_check'])
    assert receipt['differences'] == 0 and receipt['independent_samples'] == 16
    assert receipt['full_keys'] == 15808 and not receipt['complete'] and proof['formal_credit'] == 0
    completion = OUT / 'COMPLETED.json'
    save(completion, dict(status='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE',
                          validated_group=evidence))
    return dict(completion=pin(completion), admission=pin(acquire), new_keys=15808, new_samples=16,
                states=ready['states'], ready=pin(OUT / 'output/SEGMENT_READY.json'), pairs=proof['pairs'],
                native=dict(compute=dict(launch=compute_launch, exit=compute_exit, log=pin(NATIVE / 'compute.log')),
                            check=dict(launch=evidence['check_launch'], exit=evidence['check_exit'],
                                       log=pin(NATIVE / 'check.log'))),
                comparison=proof['partial_check'], compression_budget_for_two_groups=budget)


def main(wait_seconds):
    deadline = time.monotonic() + wait_seconds
    previous = None
    while True:
        state = observe()
        current = tuple((state[name]['completed'], state[name]['released'])
                        for name in ('month', 'daily', 'technical'))
        if previous != current:
            activity('PREDECESSORS_READ_BACK', observation=state)
            previous = current
        if state['ready_to_try_existing_lease']:
            with LOCK.open('rb') as lease:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    try:
                        outcome = run_under_lease(lease, state)
                    except Exception as error:
                        activity('ISOLATED_ATTEMPT_FAILED', error=repr(error))
                        raise
                    finally:
                        activity('LEAVING_SHARED_LEASE', pid=os.getpid())
                    break
        if time.monotonic() >= deadline:
            save(HERE / 'QUEUE_BLOCKER.json', state)
            return 75
        time.sleep(min(20, max(0, deadline - time.monotonic())))

    observed = observe()
    assert os.getpid() not in observed['existing_lease']['observed_open_pids']
    report = dict(
        status='ISOLATED_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED',
        at=now(), task=TASK, formal_axis_scope=SCOPE, retained_historical_exit=None,
        evidence=outcome, shared_lease_released=observed['existing_lease'],
        prior_segment={'keys': 16016, 'samples': 38},
        combined_isolated={'segments': 2, 'keys': 31824, 'samples': 54},
        pending={'segments': 14, 'keys': 224016, 'samples': 258},
        finite_arithmetic_samples=0, whole_year_complete=False, formal_ledger_writes=0, clickup_writes=0)
    save(HERE / 'RESULT.json', report)
    checked = read(HERE / 'RESULT.json')
    assert checked == report
    print(json.dumps(dict(status=report['status'], task=TASK, evidence=pin(HERE / 'RESULT.json')), ensure_ascii=False))
    return 0


if __name__ == '__main__':
    assert len(sys.argv) == 2
    raise SystemExit(main(int(sys.argv[1])))

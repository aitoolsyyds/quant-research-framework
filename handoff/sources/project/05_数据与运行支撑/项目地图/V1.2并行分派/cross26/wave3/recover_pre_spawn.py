"""Retry the exact frozen segment after a proved local pre-spawn exception."""
import ast
from functools import partial
import inspect
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryFile
from types import FunctionType, SimpleNamespace

from prepare import HERE, LOCK, OUT, TASK, now, observe, pin, read, save
import run_segment

RECOVERY = HERE / 'retry_001'
OLD_CONTROLLER = HERE / 'WAIT002_STARTED.json'
FAILURE = HERE / 'WAIT002_PRE_SPAWN_FAILURE.json'


def pin_failure(exit_code):
    assert exit_code == 1
    previous = read(OLD_CONTROLLER)
    acquired = read(HERE / 'LOCK_ACQUIRED.json')
    assert previous['new_waiter_pid'] == acquired['pid']
    trail = (HERE / 'ACTIVITY.jsonl').read_text()
    assert "has no attribute 'STDOUT'" in trail and trail.rstrip().endswith('"pid": 6489}')
    assert not (HERE / 'RESULT.json').exists() and not (OUT / 'COMPLETED.json').exists()
    assert not (OUT / 'output').exists() and not (OUT / 'validation_output').exists()
    (log,) = run_segment.NATIVE.iterdir()
    assert log.name == 'compute.log' and log.stat().st_size == 0
    state = observe()
    assert acquired['pid'] not in state['existing_lease']['observed_open_pids']
    assert state['ready_to_try_existing_lease']
    from resume_wait import process_identity
    assert process_identity(acquired['pid']) != tuple(acquired['identity'])
    return dict(at=now(), task=TASK, actual_previous_exit=exit_code, previous_waiter=pin(OLD_CONTROLLER),
                prior_lock_acquired=pin(HERE / 'LOCK_ACQUIRED.json'), failed_log=pin(log),
                actual_cause='missing subprocess.STDOUT in the isolated supervisor adapter',
                prior_native_launches=0, prior_native_exit=None, prior_product_members=0,
                prior_lease_released=True, isolated_preflight=pin(HERE / 'SEGMENT_PREFLIGHT.json'))


def corrected_supervisor(descriptor):
    factory = run_segment.binding.C.supervisor_factory
    selected = FunctionType(factory.__code__, factory.__globals__ | {'H': RECOVERY})
    supervisor = selected(run_segment.RELEASE)
    adapter = SimpleNamespace(**vars(subprocess))
    adapter.Popen = partial(subprocess.Popen, pass_fds=(descriptor,))
    supervisor.subprocess = adapter
    return supervisor


def smoke():
    with TemporaryFile(dir=RECOVERY) as descriptor:
        expected = os.fstat(descriptor.fileno())
        supervisor = corrected_supervisor(descriptor.fileno())
        code = 'import os,sys,time; s=os.fstat(int(sys.argv[1])); print(s.st_dev,s.st_ino); time.sleep(0.8)'
        supervisor.EXACT_ARGV = [sys.executable, '-B', '-c', code, str(descriptor.fileno())]
        supervisor.phase('inherited_fd_smoke', 'check')
    native = RECOVERY / 'native/inherited_fd_smoke'
    receipt = read(native / 'check.exit.json')
    assert receipt['native_exit'] == 0 and receipt['source'] == 'OWN_SUBPROCESS_WAIT'
    assert (native / 'check.log').read_text().strip() == f'{expected.st_dev} {expected.st_ino}'
    smoke_path = RECOVERY / 'SUPERVISION_SMOKE.json'
    save(smoke_path, dict(at=now(), runner_executed=True, inherited_fd_verified=True,
                          actual_exit=pin(native / 'check.exit.json'), shared_lock_attempted=False))
    return smoke_path


def run(previous_code, wait_seconds):
    assert not RECOVERY.exists() and not FAILURE.exists()
    failure = pin_failure(previous_code)
    save(FAILURE, failure)
    RECOVERY.mkdir()
    proof = smoke()
    original = run_segment.run_under_lease
    source = inspect.getsource(original)
    old, new = "HERE / 'LOCK_ACQUIRED.json'", "RECOVERY / 'LOCK_ACQUIRED.json'"
    assert source.count(old) == 1
    body = ast.parse(source.replace(old, new))
    namespace = original.__globals__ | {
        'RECOVERY': RECOVERY, 'NATIVE': RECOVERY / 'native' / TASK, 'native_binding': corrected_supervisor
    }
    exec(compile(body, str(Path(run_segment.__file__)) + ':separate_receipt_after_pre_spawn_failure', 'exec'), namespace)
    run_segment.run_under_lease = namespace['run_under_lease']

    original_save = run_segment.save

    def save_retry(path, content):
        if path == HERE / 'QUEUE_BLOCKER.json':
            path = RECOVERY / 'QUEUE_BLOCKER.json'
        if path == HERE / 'RESULT.json':
            content = content | {'prior_pre_spawn_failure': pin(FAILURE), 'retry_supervision_smoke': pin(proof)}
        original_save(path, content)

    # The original runner verifies its exact result round trip; add these pins to a separate handoff.
    def save_for_retry(path, content):
        if path == HERE / 'RESULT.json':
            original_save(path, content)
        else:
            save_retry(path, content)

    run_segment.save = save_for_retry
    from resume_wait import process_identity
    started = RECOVERY / 'STARTED.json'
    save(started, dict(at=now(), task=TASK, pid=os.getpid(), identity=process_identity(os.getpid()),
                       actual_helper_argv=list(sys.orig_argv), helper=pin(__file__),
                       runner=pin(run_segment.__file__), reused_frozen_plan=pin(OUT / 'PLAN.json'),
                       prior_pre_spawn_failure=pin(FAILURE), supervision_smoke=pin(proof),
                       predecessor_readback=observe()))
    rc = run_segment.main(wait_seconds)
    save(RECOVERY / 'TERMINAL.json', dict(at=now(), actual_return_code=rc, started=pin(started),
                                         result=pin(HERE / 'RESULT.json') if rc == 0 else None,
                                         lock_reacquired=pin(RECOVERY / 'LOCK_ACQUIRED.json')
                                         if (RECOVERY / 'LOCK_ACQUIRED.json').exists() else None))
    return rc


if __name__ == '__main__':
    assert len(sys.argv) == 3
    raise SystemExit(run(int(sys.argv[1]), int(sys.argv[2])))

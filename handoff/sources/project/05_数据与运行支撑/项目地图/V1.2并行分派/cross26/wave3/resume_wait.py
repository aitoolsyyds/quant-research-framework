"""Recover a wait-only timeout without restarting any native factor process."""
import os
import subprocess
import sys

from prepare import GOAL, HERE, LOCK, OUT, TASK, now, observe, pin, read, save
import run_segment

sys.path.insert(0, str(GOAL.parent / '本地自动流水线_2026-12-03/scheduler_v2'))
from processes import process_identity

FIRST = HERE / 'WAIT001_OBSERVED.json'
TERMINAL = HERE / 'WAIT001_TERMINAL.json'
BLOCKER = HERE / 'QUEUE_BLOCKER.json'


def first_observation():
    pid = 78972
    ps = subprocess.run(['ps', '-ww', '-p', str(pid), '-o', 'command='],
                        capture_output=True, text=True, check=True)
    assert 'cross26/wave3/run_segment.py 2400' in ps.stdout
    identity = process_identity(pid)
    assert identity is not None
    state = observe()
    assert not state['ready_to_try_existing_lease']
    assert pid not in state['existing_lease']['observed_open_pids']
    assert not (HERE / 'LOCK_ACQUIRED.json').exists() and not (OUT / 'output').exists()
    save(FIRST, dict(at=now(), task=TASK, pid=pid, identity=identity, command=ps.stdout.strip(),
                     observer_wait_limit_seconds=2400, waiter_script=pin(HERE / 'run_segment.py'),
                     observation=state, expected_terminal_code_for_timeout=75))


def no_first_native_attempt(exit_code):
    historical = read(FIRST)
    assert exit_code == historical['expected_terminal_code_for_timeout'] == 75
    assert process_identity(historical['pid']) != tuple(historical['identity'])
    assert historical['waiter_script'] == pin(HERE / 'run_segment.py')
    blocker = read(BLOCKER)
    assert not blocker['ready_to_try_existing_lease'] and blocker['no_lock_attempt']
    assert not (HERE / 'LOCK_ACQUIRED.json').exists() and not run_segment.NATIVE.exists()
    assert not (OUT / 'output').exists() and not (OUT / 'validation_output').exists()
    assert not (OUT / 'COMPLETED.json').exists() and not (HERE / 'RESULT.json').exists()
    activity = (HERE / 'ACTIVITY.jsonl').read_text()
    assert 'SHARED_HEAVY_ACQUIRED' not in activity and 'ISOLATED_ATTEMPT_FAILED' not in activity
    return dict(first_observed=pin(FIRST), first_timeout=pin(BLOCKER), first_actual_wait_exit=exit_code,
                first_wait_pid=historical['pid'], exact_first_pid_gone=True, first_lock_attempts=0,
                first_cross26_native_launches=0, first_factor_output_members=0)


def start_after_actual_timeout(exit_code, seconds):
    assert 0 < seconds
    terminal = no_first_native_attempt(exit_code)
    if not TERMINAL.exists():
        save(TERMINAL, dict(at=now(), task=TASK, **terminal))
    else:
        assert all(read(TERMINAL)[key] == value for key, value in terminal.items())
    earlier = observe()
    assert os.getpid() not in earlier['existing_lease']['observed_open_pids']
    assert earlier['existing_lease']['path'] == str(LOCK)
    start = HERE / 'WAIT002_STARTED.json'
    save(start, dict(at=now(), same_cross26_task=TASK, new_waiter_pid=os.getpid(),
                     new_waiter_identity=process_identity(os.getpid()),
                     actual_helper_argv=list(sys.orig_argv), helper=pin(__file__),
                     prior_native_waiter=pin(TERMINAL),
                     disposition='WAIT_ONLY_RESUBMISSION_SAME_FROZEN_SCOPE',
                     new_wait_limit_seconds=seconds, predecessor_readback=earlier,
                     same_lock_device=earlier['existing_lease']['device'],
                     same_lock_inode=earlier['existing_lease']['inode'],
                     producer_preflight=pin(HERE / 'SEGMENT_PREFLIGHT.json'),
                     runner=pin(HERE / 'run_segment.py')))
    original_save = run_segment.save

    def save_second_generation(path, content):
        if path == BLOCKER:
            path = HERE / 'WAIT002_QUEUE_BLOCKER.json'
        original_save(path, content)

    run_segment.save = save_second_generation
    rc = run_segment.main(seconds)
    save(HERE / 'WAIT002_TERMINAL.json', dict(at=now(), actual_return_code=rc,
                                            started=pin(start), predecessor_readback=observe(),
                                            result=pin(HERE / 'RESULT.json') if rc == 0 else None))
    return rc


if __name__ == '__main__':
    if sys.argv[1:] == ['observe-first']:
        first_observation()
    else:
        assert len(sys.argv) == 4 and sys.argv[1] == 'resume-after-actual-exit'
        raise SystemExit(start_after_actual_timeout(int(sys.argv[2]), int(sys.argv[3])))

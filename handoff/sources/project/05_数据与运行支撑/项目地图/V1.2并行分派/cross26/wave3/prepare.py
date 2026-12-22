"""Freeze this attempt's isolated 2016 plan and inspect predecessors without taking a lease."""
from collections import Counter
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PARALLEL = HERE.parents[1]
WAVE1, WAVE2 = (HERE.parent / name for name in ('wave1', 'wave2'))
sys.path[:0] = [str(WAVE2), str(WAVE1)]
from prepare_2016 import GOAL, PROGRAM, SCOPE, doc, pin, save, read, execution, inventory
from receipts import segment_invocation
from replay_bucket37 import referenced

JOB = '016_024'
TASK = f'{SCOPE}.segment.{JOB}'
OUT = HERE / TASK
LOCK = PARALLEL / 'v12-heavy.lock'
DAILY = PARALLEL / 'daily6/wave3'
MONTHLY = PARALLEL / 'monthly/wave9'
TECH = PARALLEL / 'technical/wave7'


def now():
    return datetime.now(ZoneInfo('Australia/Melbourne')).isoformat()


def lines(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()] if path.is_file() else []


def matching_events(path, event, **fields):
    return [item for item in lines(path) if item['event'] == event
            and all(item.get(name) == value for name, value in fields.items())]


def lock_state():
    st = LOCK.stat()
    result = subprocess.run(['lsof', '-nP', '-Fp', str(LOCK)], capture_output=True, text=True)
    assert result.returncode in (0, 1) and not result.stderr, result.stderr
    pids = [int(line[1:]) for line in result.stdout.splitlines() if line.startswith('p')]
    return dict(path=str(LOCK), device=st.st_dev, inode=st.st_ino, observed_open_pids=pids,
                lsof_exit=result.returncode, acquired=False)


def month_evidence(lock):
    verified_path = MONTHLY / 'month61.43.2013/VERIFIED.json'
    body = read(verified_path)
    (acquire,) = matching_events(MONTHLY / 'ACTIVITY.jsonl', 'SHARED_HEAVY_LOCK_ACQUIRED',
                                 scope='month61.43.2013')
    assert (acquire['device'], acquire['inode']) == (lock['device'], lock['inode'])
    assert body['scope'] == 'month61.43.2013' and body['status'] == 'PASS'
    exit_path = MONTHLY / 'production_run.exit'
    assert exit_path.read_text().strip() == '0'
    for phase in ('native_compute', 'native_B'):
        terminal = referenced(body[phase]['receipt'])
        assert terminal['native_exit'] == terminal['supervisor_exit'] == 0
    assert body['B_summary']['differences'] == {'structure': 0, 'sample': 0}
    released = acquire['pid'] not in lock['observed_open_pids']
    return dict(task=body['scope'], completed=True, released=released, lease_acquired=acquire,
                own_exit=pin(exit_path), verification=pin(verified_path),
                native_exits={kind: body[kind]['receipt'] for kind in ('native_compute', 'native_B')})


def daily_evidence(lock):
    task = 'other39-daily6.50.2023'
    activity = DAILY / 'ACTIVITY.jsonl'
    acquired = matching_events(activity, 'SHARED_HEAVY_ACQUIRED', scope=task)
    old_error = DAILY / 'run_001/native/producer_preflight.exit.json'
    failure = None
    if old_error.exists():
        ref = pin(old_error)
        body = referenced(ref)
        if body['native_exit'] != 0:
            launch = referenced(body['launch'])
            assert body['pid'] == launch['pid'] and body['native_wait'] is True and acquired
            hold = referenced(acquired[0]['admission'])
            assert (hold['device'], hold['inode']) == (lock['device'], lock['inode'])
            assert hold['pid'] == launch['parent_pid']
            message = Path(body['log']['path']).read_text().splitlines()[-1]
            assert pin(Path(body['log']['path'])) == body['log']
            failure = dict(attempt_exit=ref, error=message, native_pid=body['pid'],
                           acquired_at=hold['at'], lock_owner_pid=hold['pid'],
                           lease_released=hold['pid'] not in lock['observed_open_pids'])
    valid = []
    for result_path in sorted(DAILY.parent.glob('wave*/RESULT.json')):
        result = read(result_path)
        if result.get('status') != 'PASS' or result.get('scope_id') != task:
            continue
        comparison = result.get('independent_comparison', {})
        admission_ref = result.get('admission')
        if comparison.get('differences') != 0 or not admission_ref:
            continue
        admission = referenced(admission_ref)
        if admission.get('task') != task:
            continue
        assert (admission['device'], admission['inode']) == (lock['device'], lock['inode'])
        for phase in ('compute', 'check'):
            terminal = referenced(result['native'][phase]['exit'])
            assert terminal['native_exit'] == terminal['supervisor_exit'] == 0
        valid.append(dict(result=pin(result_path), admission=admission_ref, owner=admission['pid'],
                          acquired_at=admission['at'], released=admission['pid'] not in lock['observed_open_pids']))
    return dict(task=task, completed=bool(valid), released=any(item['released'] for item in valid),
                successful_evidence=valid, retained_first_failure=failure, exact_source=pin(activity))


def technical_evidence(lock):
    queue = read(TECH / 'QUEUE.json')
    assert queue['same_existing_lock'] == str(LOCK) and queue['lock_inode'] == lock['inode']
    attempt = TECH / 'queue_attempt.exit'
    candidate_ids = (186819, 188803)
    trail = TECH / 'TRIALS.jsonl'
    starts, ends = matching_events(trail, 'LOCK_ACQUIRED'), matching_events(trail, 'LEAVING_LOCK_CONTEXT')
    completions = matching_events(trail, 'ALL_READ_BACK')
    by_id = {}
    for candidate in candidate_ids:
        readback = TECH / f'2010_03_{candidate}/READBACK.json'
        if readback.is_file():
            data = read(readback)
            assert data['record']['native'] == candidate
            assert data['structure_differences'] == data['numeric_differences'] == 0
            by_id[candidate] = pin(readback)
    successful_exit = bool(completions and len(by_id) == len(candidate_ids) and starts and ends)
    owner = starts[-1] if starts else None
    if owner:
        assert (owner['device'], owner['inode']) == (lock['device'], lock['inode'])
    return dict(task=queue['scope'], completed=successful_exit,
                released=bool(successful_exit and owner['pid'] not in lock['observed_open_pids']),
                candidate_ids=candidate_ids, readbacks=by_id, acquired=owner,
                leaving_lock_context=ends[-1] if ends else None,
                queue=pin(TECH / 'QUEUE.json'), first_queue_attempt_exit=int(attempt.read_text()),
                first_queue_attempt_receipt=pin(attempt), active_trial=pin(trail) if trail.exists() else None)


def observe():
    lease = lock_state()
    month, daily, tech = (callback(lease) for callback in (month_evidence, daily_evidence, technical_evidence))
    credit = all(item['completed'] and item['released'] for item in (month, daily, tech))
    if credit:
        month_stamp = datetime.fromisoformat(month['lease_acquired']['at'])
        tech_stamp = datetime.fromisoformat(tech['acquired']['at'])
        assert any(item['released'] and month_stamp < datetime.fromisoformat(item['acquired_at']) < tech_stamp
                   for item in daily['successful_evidence'])
    return dict(at=now(), ready_to_try_existing_lease=credit, existing_lease=lease,
                month=month, daily=daily, technical=tech, no_lock_attempt=True)


def stage():
    import numpy as np
    queue_report = pin(WAVE2 / 'QUEUE_ADMISSION_2016_B00.json')
    report = referenced(queue_report)
    old_argv = report['ready_for_native_launch']
    root_prior = referenced(report['original_independent_selection'])
    assert JOB == old_argv['segment']
    assert root_prior['original_scope_queue'] == report['original_scope_queue']
    assert root_prior['original_input_source'] == report['adopted_input']
    (older,) = [row for row in referenced(report['original_scope_queue'])['jobs'] if row['id'] == JOB]
    old_plan = doc(older['plan'])
    previous = doc(old_argv['isolated_plan'])
    assert previous | {'execution_invocation': old_plan['execution_invocation']} == old_plan
    old_output = Path(old_plan['execution_invocation']['target'])
    assert not old_output.is_dir() or not any(old_output.iterdir())
    old_native = GOAL / f'cross26_2016_independent_execution_v2/years/2016/native/{TASK}'
    old_launch = pin(old_native / 'compute.launch.json')
    assert not (old_native / 'compute.exit.json').exists()
    assert not Path(previous['execution_invocation']['target']).exists()

    plan = deepcopy(previous)
    OUT.mkdir()
    packet, wrapper, target = (OUT / name for name in ('PLAN.json', 'PLAN_REF.json', 'output'))
    invocation = plan['execution_invocation']
    invocation.update(plan_ref_file=str(wrapper), target=str(target))
    for field in ('expected_segment_argv', 'expected_runtime_argv'):
        invocation[field][-2:] = [str(wrapper), str(target)]
    assert plan | {'execution_invocation': old_plan['execution_invocation']} == old_plan
    save(packet, plan)
    ref = pin(packet)
    save(wrapper, ref)
    argv = segment_invocation(plan, ref)
    request, gold, _ = execution.context(plan)
    blocks, endpoints = inventory(request, plan['offsets'])
    dates = {day for block in blocks.values() for day in block}
    assert plan['expected_keys'] == 15808 and endpoints == 252 and len(dates) == 16

    with np.load(Path(request['input']['output_mask']['path']), allow_pickle=False) as mask:
        days = mask['observations'].tolist()
        native = mask['native']
        projected = {(day, int(sec)) for idx, day in enumerate(days) if day in dates
                     for sec, state in zip(native, mask['state'][idx], strict=True)
                     if int(sec) % 64 == 0 and state == 1}
    assert len(projected) * len(request['sources']) == 15808 and len(request['sources']) == 26
    cases = [value for value in gold['values'] if value['key'][0] in dates]
    assert Counter(tuple(value['key']) for value in cases) == Counter(map(tuple, plan['prespecified_sample_keys']))
    assert all((value['key'][0], value['key'][1]) in projected and value['key'][3] == 'raw' for value in cases)
    assert len(cases) == 16 and all(value['state'] == 'HELD' and value['raw'] is None for value in cases)
    cases_path = OUT / 'FIXED_EXPECTATIONS.json'
    save(cases_path, [dict(key=value['key'], expected_state=value['state'], reasons=value['held_reasons'])
                      for value in cases])
    payload = dict(
        status='ORIGINAL_ENTRY_AND_FROZEN_SEGMENT_PREFLIGHT_PASSED_NO_COMPUTE',
        at=now(), task=TASK, source_queue_admission=queue_report, plan=ref, wrapper=pin(wrapper),
        argv=argv, original_launch=old_launch, original_compute_exit=None, frozen_expected_keys=15808,
        fixed_state_expectations=pin(cases_path), fixed_samples=16, from_date=min(dates), to_date=max(dates),
        prior_approved_scope=report['adopted_input'], source_pin_count=len(plan['source_pins']),
        output=str(target), native_factor_launches=0, shared_lease_attempts=0,
        unchanged_budget=dict(rss_bytes=plan['rss_bytes'], threads=plan['threads'], output_bytes=plan['output_bytes'])
    )
    save(HERE / 'SEGMENT_PREFLIGHT.json', payload)


if __name__ == '__main__':
    assert sys.argv[1:] in (['stage'], ['observe'])
    if sys.argv[1] == 'stage':
        stage()
    else:
        print(json.dumps(observe(), ensure_ascii=False, indent=2))

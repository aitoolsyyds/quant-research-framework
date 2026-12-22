"""Prepare the original 2016 bucket-00 queue after its verified first segment."""
from collections import Counter
from copy import deepcopy
from datetime import datetime
from pathlib import Path
import sys
from types import FunctionType, SimpleNamespace
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
WAVE1 = HERE.parent / 'wave1'
sys.path.insert(0, str(WAVE1))
from replay_segment import GOAL, QUEUE, PROGRAM, BRIDGE, binding, doc, pin, save
from replay_bucket37 import read
from receipts import segment_invocation
from pair_validation import inventory
import execution

assert Path(execution.__file__) == PROGRAM / 'execution.py'
assert Path(binding.__file__) == BRIDGE / 'binding.py'
SCOPE = 'cross26.00.2016'
TARGET = HERE / SCOPE
OWNER = GOAL / 'cross26_2016_independent_execution_v2'
REPLAY = WAVE1 / 'replay_2016_000_008/REPLAY.json'
SELECTED = ['000_008', '016_024']


class PlannedNativeStart(Exception):
    """The dry run reached the established runner's first native launch."""

    def __init__(self, task, phase, argv):
        self.task, self.phase, self.argv = task, phase, argv


class DrySupervisor:
    def phase(self, task, phase):
        raise PlannedNativeStart(task, phase, self.EXACT_ARGV)


def prepare_file(path, value):
    if path.exists():
        assert read(path) == value, path
    else:
        save(path, value)


def isolated_job(old_job):
    old_plan = doc(old_job['plan'])
    plan = deepcopy(old_plan)
    local = TARGET / 'segments' / old_job['id']
    wrapper, output = local / 'PLAN_REF.json', local / 'output'
    local.mkdir(parents=True, exist_ok=True)
    invocation = plan['execution_invocation']
    invocation.update(plan_ref_file=str(wrapper), target=str(output))
    for field in ('expected_segment_argv', 'expected_runtime_argv'):
        invocation[field][-2:] = [str(wrapper), str(output)]
    assert plan | {'execution_invocation': old_plan['execution_invocation']} == old_plan
    target = local / 'PLAN.json'
    prepare_file(target, plan)
    ref = pin(target)
    prepare_file(wrapper, ref)
    argv = segment_invocation(plan, ref)
    assert argv[-2:] == [str(wrapper), str(output)]
    assert not output.exists()
    return old_job | {'directory': str(local), 'plan': ref}, argv


def preflight():
    source = pin(QUEUE / 'QUEUE.json')
    queue = doc(source)
    assert queue['scope'] == SCOPE
    root_adoption = binding.adoption('2016')
    assert root_adoption == doc(queue['input_source_binding'])
    selection = read(OWNER / 'SELECTION.json')
    assert selection['original_scope_queue'] == source
    assert selection['original_input_source'] == queue['input_source_binding']
    old_process = OWNER / 'years/2016/STARTED.json'
    old_real = read(old_process)
    sys.path.insert(0, str(GOAL.parent / '本地自动流水线_2026-12-03/scheduler_v2'))
    from processes import process_identity
    assert process_identity(old_real['pid']) != tuple(old_real['identity'])

    initial_job = queue['jobs'][0]
    assert initial_job['id'] == SELECTED[0]
    proof = read(REPLAY)
    original = Path(initial_job['directory']) / 'COMPLETED.json'
    assert proof['historical_completion'] == pin(original)
    item = read(original)['validated_group']
    validated = binding.V
    assert validated == PROGRAM
    assert binding.C.validated_job(queue, initial_job, item)['keys'] == 16016
    rerun = binding.C.validated_job(queue, initial_job, proof['receipts'])
    assert rerun['keys'] == 16016 and doc(rerun['partial_check'])['independent_samples'] == 38
    assert rerun['pairs'] == proof['checked_pair_members']
    assert doc(rerun['partial_check'])['differences'] == 0

    local_jobs = [initial_job]
    recorded = []
    used_keys = Counter()
    actual_all_days = []
    for index, old_job in enumerate(queue['jobs']):
        old_plan = doc(old_job['plan'])
        if index > 0:
            old_output = Path(old_plan['execution_invocation']['target'])
            assert not old_output.is_dir() or not list(old_output.iterdir())
            assert not (Path(old_job['directory']) / 'COMPLETED.json').exists()
            job, argv = isolated_job(old_job)
            local_jobs.append(job)
        else:
            job, argv = initial_job, None
        plan = doc(job['plan'])
        request, gold, capsule = execution.context(plan)
        blocks, full_endpoints = inventory(request, job['offsets'])
        days = [day for block in blocks.values() for day in block]
        assert days == plan['selected_endpoint_dates'] and full_endpoints == queue['full_output_endpoints']
        assert plan['request'] == queue['request'] and plan['gold'] == queue['gold']
        assert plan['scope'] == request['scope'] and capsule['request'] == queue['request']
        expected = Counter(tuple(value['key']) for value in gold['values'] if value['key'][0] in set(days))
        assert Counter(map(tuple, plan['prespecified_sample_keys'])) == expected
        assert len(expected) == job['sample_count'] and not (expected & used_keys)
        used_keys.update(expected)
        actual_all_days.extend(days)
        recorded.append(dict(
            segment=job['id'], old_plan=old_job['plan'], isolated_plan=job['plan'], producer_argv=argv,
            offsets=job['offsets'], sessions=len(days), from_date=days[0], to_date=days[-1],
            keys=job['expected_keys'], fixed_samples=job['sample_count'],
            validated_source_pins=len(plan['source_pins']),
            status='EXISTING_SEGMENT_PRESERVED' if index == 0 else 'NATIVE_ENTRY_PREFLIGHT_ONLY'
        ))

    assert len(actual_all_days) == len(set(actual_all_days)) == 252
    assert sorted(actual_all_days) == actual_all_days and queue['keys'] == 255840
    assert len(used_keys) == queue['sample_count'] == 312
    assert sum(row['keys'] for row in recorded) == queue['keys']
    assert [offset for job in local_jobs for offset in job['offsets']] == queue['full_offsets']
    isolated = queue | {'jobs': local_jobs}
    queue_path = TARGET / 'QUEUE.json'
    prepare_file(queue_path, isolated)
    queue_ref = pin(queue_path)
    selection = dict(scope=SCOPE, scope_queue=queue_ref, allowed_segments=SELECTED)

    # Reuse the exact production runner with an isolated native owner. The dry supervisor stops
    # immediately when the runner reaches its first real compute call.
    native_runner = binding.C.run_segments
    runner = FunctionType(native_runner.__code__, native_runner.__globals__ | {
        'H': TARGET, 'original': SimpleNamespace(job=binding.job)
    }, native_runner.__name__, native_runner.__defaults__, native_runner.__closure__)
    prefix = runner(selection | {'allowed_segments': SELECTED[:1]}, DrySupervisor())
    assert prefix['validated_groups'] == [item] and prefix['formal_credit'] == 0
    try:
        runner(selection, DrySupervisor())
    except PlannedNativeStart as planned:
        assert planned.task == SCOPE + '.segment.016_024' and planned.phase == 'compute'
        assert planned.argv == recorded[1]['producer_argv']
    else:
        raise AssertionError('Expected the first missing segment to be selected')

    try:
        runner(selection | {'allowed_segments': ['000_008', '240_248']}, DrySupervisor())
    except ValueError as error:
        assert str(error) == 'ROOT_CONTIGUOUS_FACTOR_SELECTION'
    else:
        raise AssertionError('The original contiguous runner accepted a tail jump')

    try:
        binding.full_collect_plan(queue_ref, TARGET / 'fullcheck_plan')
    except FileNotFoundError as error:
        blocked = Path(error.filename)
        assert blocked == TARGET / 'segments/016_024/COMPLETED.json'
    else:
        raise AssertionError('The full collector accepted a missing segment')
    assert not (TARGET / 'native').exists() and not (TARGET / 'fullcheck_plan').exists()

    admission = dict(
        status='ORIGINAL_NATIVE_QUEUE_PREFLIGHT_PASSED_WAITING_IN_EXISTING_LOCK_ORDER',
        at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(), task=SCOPE,
        original_scope_queue=source, isolated_queue=queue_ref, adopted_input=queue['input_source_binding'],
        original_independent_selection=pin(OWNER / 'SELECTION.json'), replay=pin(REPLAY),
        original_2016_process_gone=True, completion_of_existing_first=pin(original),
        first_missing_selection=selection, ready_for_native_launch=recorded[1],
        releases=dict(segment=pin(PROGRAM / 'RELEASE.json'), planner=pin(Path(binding.C.__file__)),
                      native_supervisor=pin(GOAL / 'fiscal_partial_recovery/supervise.py'),
                      receipts=pin(PROGRAM / 'receipts.py')),
        passed_next_selection_dry_run=True, tail_jump_rejection='ROOT_CONTIGUOUS_FACTOR_SELECTION',
        full_collection_missing= str(blocked), full_collection_block_confirmed=True,
        total_sessions=252, recovered_sessions=16, pending_sessions=236,
        total_keys=255840, recovered_keys=16016, pending_keys=239824,
        total_samples=312, recovered_samples=38, pending_samples=274, segments=recorded,
        original_resources=dict(rss_bytes=1 << 30, threads=2, annual_output_bytes=256 << 20),
        existing_lock=str(HERE.parents[1] / 'v12-heavy.lock'), heavy_lock_acquired=False,
        coordinator_sequence=['fiscal', 'monthly', 'daily6', 'technical'],
        native_factor_calls=0, formal_credit=0
    )
    save(HERE / 'QUEUE_ADMISSION_2016_B00.json', admission)
    print(admission['status'])


if __name__ == '__main__':
    assert len(sys.argv) == 1
    preflight()

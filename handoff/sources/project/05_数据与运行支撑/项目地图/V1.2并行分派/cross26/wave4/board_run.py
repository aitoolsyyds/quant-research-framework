"""Run one authorized compact 2016 segment with the original Board path contract."""
from copy import deepcopy
import fcntl
from functools import partial
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType, SimpleNamespace

HERE = Path(__file__).resolve().parent
WAVE3 = HERE.parent / 'wave3'
sys.path.insert(0, str(WAVE3))
from prepare import GOAL, LOCK, SCOPE, TASK, doc, now, observe, pin, read, referenced, save
from run_segment import RELEASE, binding, program_contract, segment_invocation
from rehearse_post import AXIS, OFFICIAL, S, reconcile
from execution import context, full_scope_output_budget

BOARD = GOAL.parent
OWNER = BOARD / 'V1.2全量验收/cross26_wave3_2016_00_offsets016_024_run_002'
OUTPUT = OWNER / 'output'
PLAN = OWNER / 'PLAN.json'
NATIVE = HERE / 'native' / TASK
PREP = HERE / 'PREFLIGHT.json'
OLD = WAVE3 / 'RESULT.json'
PARALLEL = HERE.parents[1]


def inspect_queue():
    previous = observe()
    assert previous['ready_to_try_existing_lease'], 'Monthly, daily and technical predecessor proofs required'
    fiscal_ref = pin(PARALLEL / 'fiscal/wave11/CROSS_RETRY_VALIDATION_BLOCKER.json')
    fiscal = referenced(fiscal_ref)
    assert fiscal['cross_scope'] == TASK and fiscal['financial_queue_exit_code'] == 75
    assert fiscal['financial_no_compute_no_check_confirmed']
    daily_ref = pin(PARALLEL / 'daily6/wave6/RECOVERY_CHAIN_TERMINAL_READBACK.json')
    daily = referenced(daily_ref)
    assert daily['scope'] == 'other39-daily6.51.2023'
    return dict(at=now(), predecessors=previous, fiscal_waiting_on_cross=fiscal_ref,
                daily_terminal_readback=daily_ref,
                other_lease_pids=previous['existing_lease']['observed_open_pids'])


def stage():
    assert OWNER.parent.resolve() == OWNER.parent and OWNER.is_relative_to(BOARD)
    assert not OWNER.exists() and not NATIVE.exists()
    old = read(OLD)
    preflight = read(WAVE3 / 'SEGMENT_PREFLIGHT.json')
    assert old['task'] == preflight['task'] == TASK
    assert old['compute_exit'] == 0 and old['native_check_exit_code'] == 1
    assert old['failure']['message'] == 'bounded_owned_pin' and old['failure']['required_checker_board'] == str(BOARD)
    assert old['actual_keys_in_producer_receipt'] == preflight['frozen_expected_keys'] == 15808
    assert old['fixed_sample_coordinates_verified'] == preflight['fixed_samples'] == 16

    original = doc(preflight['plan'])
    plan = deepcopy(original)
    wrapper = OWNER / 'PLAN_REF.json'
    invocation = plan['execution_invocation']
    invocation.update(plan_ref_file=str(wrapper), target=str(OUTPUT))
    for field in ('expected_segment_argv', 'expected_runtime_argv'):
        invocation[field][-2:] = [str(wrapper), str(OUTPUT)]
    assert plan | {'execution_invocation': original['execution_invocation']} == original
    assert len(plan['source_pins']) == 204
    assert plan['offsets'] == [16, 24] and len(plan['prespecified_sample_keys']) == 16
    request, gold, capsule = context(plan)
    assert request['scope'] == gold['scope'] == plan['scope']
    assert capsule['request'] == old['frozen_request'] == plan['request']
    assert old['frozen_gold'] == plan['gold']
    before = inspect_queue()
    assert not before['other_lease_pids'], 'Another process has the shared lease file open'

    OWNER.mkdir()
    save(PLAN, plan)
    ref = pin(PLAN)
    save(wrapper, ref)
    argv = segment_invocation(plan, ref)
    guard = Path(old['failure']['guard_source']['path'])
    import importlib.util
    spec = importlib.util.spec_from_file_location('_exact_cross26_board_read_guard', guard)
    common = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(common)
    assert common.BOARD == BOARD and common.read(ref) == PLAN.read_bytes()
    save(PREP, dict(
        at=now(), task=TASK, scope=SCOPE, owner=str(OWNER), plan=ref, actual_compute_argv=argv,
        exact_source_pins=204, frozen_source_set_sha256=pin(Path(preflight['plan']['path']))['sha256'],
        old_compute_preserved=pin(OLD), original_guard=pin(guard), board_plan_native_read_passed=True,
        expected_keys=15808, expected_samples=16, unchanged_offsets=plan['offsets'],
        owned_queue_before=before, board_output_not_yet_created=not OUTPUT.exists(),
        resource_caps=dict(rss=plan['rss_bytes'], threads=plan['threads'], output=plan['output_bytes'])))
    return argv


def run():
    argv = stage()
    plan_ref = pin(PLAN)
    prep = read(PREP)
    before = inspect_queue()
    assert not before['other_lease_pids'], 'Shared queue changed before the attempt'
    factory = binding.C.supervisor_factory
    supervisor = FunctionType(factory.__code__, factory.__globals__ | {'H': HERE})(RELEASE)
    for name in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS',
                 'VECLIB_MAXIMUM_THREADS', 'NUMEXPR_NUM_THREADS', 'ARROW_NUM_THREADS'):
        os.environ[name] = '2'
    with LOCK.open('rb') as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lease_info = os.fstat(lease.fileno())
        assert (lease_info.st_dev, lease_info.st_ino) == tuple(
            before['predecessors']['existing_lease'][field] for field in ('device', 'inode'))
        gate = inspect_queue()
        assert set(gate['other_lease_pids']) == {os.getpid()}
        adapter = SimpleNamespace(**vars(subprocess))
        adapter.Popen = partial(subprocess.Popen, pass_fds=(lease.fileno(),))
        supervisor.subprocess = adapter
        lock_start = HERE / 'LOCK_ACQUIRED.json'
        save(lock_start, dict(at=now(), task=TASK, controller_pid=os.getpid(),
                              controller_identity=supervisor.process_identity(os.getpid()),
                              actual_launcher_argv=list(sys.orig_argv), launcher=pin(__file__),
                              lock=str(LOCK), device=lease_info.st_dev, inode=lease_info.st_ino,
                              fd=lease.fileno(), admission=gate, source_preflight=pin(PREP)))
        try:
            assert not OUTPUT.exists()
            supervisor.EXACT_ARGV = argv
            supervisor.phase(TASK, 'compute')
            ready_ref = pin(OUTPUT / 'SEGMENT_READY.json')
            ready = doc(ready_ref)
            assert ready['keys'] == 15808 and ready['states'] == {'HELD': 15808}
            assert ready['offsets'] == [16, 24] and len(ready['files']) == 4
            assert all(Path(member['path']).resolve() == Path(member['path'])
                       and Path(member['path']).parent == OUTPUT for member in ready['files'])
            budget = full_scope_output_budget(doc(ready['request']), ready['files'])
            compute = {name: pin(NATIVE / ('compute.' + name))
                       for name in ('launch.json', 'exit.json', 'log')}
            queue = dict(request=ready['request'], gold=doc(plan_ref)['gold'], full_output_endpoints=252)
            job = dict(id='016_024', offsets=[16, 24], expected_keys=15808, sample_count=16,
                       directory=str(OWNER), plan=plan_ref)
            validation, check_argv = binding.C.make_validation(job, compute['launch.json'], compute['exit.json'])
            assert check_argv == program_contract(doc(validation), validation)
            supervisor.EXACT_ARGV = check_argv
            supervisor.phase(TASK, 'check')
            receipt_pins = dict(proof=pin(OWNER / 'validation_output/PAIR_VALIDATION.json'),
                                validation_plan=validation, expected_validation_argv=check_argv,
                                check_launch=pin(NATIVE / 'check.launch.json'),
                                check_exit=pin(NATIVE / 'check.exit.json'))
            proof = binding.C.validated_job(queue, job, receipt_pins)
            check = doc(proof['partial_check'])
            assert check['independent_samples'] == 16 and check['full_keys'] == 15808
            assert check['differences'] == 0 and check['complete'] is False and proof['formal_credit'] == 0
            marker = OWNER / 'COMPLETED.json'
            save(marker, dict(status='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE',
                              validated_group=receipt_pins, formal_credit=0))
        except Exception as error:
            save(HERE / 'FAILURE.json', dict(at=now(), task=TASK, error=repr(error),
                                            preflight=pin(PREP), acquisition=pin(lock_start),
                                            no_formal_write=True, no_auto_retry=True))
            raise
        finally:
            save(HERE / 'LOCK_RELEASING.json', dict(at=now(), pid=os.getpid(), inode=lease_info.st_ino,
                                                   lease_evidence=pin(lock_start)))

    after = observe()['existing_lease']
    assert os.getpid() not in after['observed_open_pids']
    assert doc(compute['exit.json'])['pid'] not in after['observed_open_pids']
    assert doc(receipt_pins['check_exit'])['pid'] not in after['observed_open_pids']
    base = read(OLD)
    assert ready['key_sha256'] == base['producer_ready_key_sha256']
    equal_payload_hashes = [new['sha256'] == old['sha256']
                            for new, old in zip(ready['files'], base['checked_members'], strict=True)]

    official, _ = reconcile(S.snapshot(OFFICIAL))
    assert SCOPE not in official[AXIS]['accepted_scopes']
    summary = dict(
        status='ISOLATED_BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED',
        at=now(), task=TASK, scope=SCOPE, owner=str(OWNER), producer_exit=compute['exit.json'],
        producer_pid=doc(compute['exit.json'])['pid'], checker_exit=receipt_pins['check_exit'],
        checker_pid=doc(receipt_pins['check_exit'])['pid'], both_native_exit_codes=[0, 0],
        checked_keys=15808, checked_state_samples=16, differences=0, states=ready['states'],
        finite_arithmetic_samples=0, whole_year_complete=False, accepted_segments_combined=2,
        isolated_combined_keys=31824, isolated_combined_samples=54,
        remaining_segments=14, remaining_keys=224016, remaining_samples=258,
        compute=compute, checker_log=pin(NATIVE / 'check.log'), completion=pin(marker),
        checks=receipt_pins, check_report=proof['partial_check'], native_ready=ready_ref,
        payload=ready['files'], board_plan=plan_ref, frozen_key_sha256=ready['key_sha256'],
        gzip_members_equal_to_preserved_attempt=equal_payload_hashes, old_rejected_provenance=pin(OLD),
        source_pins_count=prep['exact_source_pins'], acquisition=pin(lock_start),
        released=pin(HERE / 'LOCK_RELEASING.json'), lock_after=after,
        budget=budget, financial_or_daily_writes=0, formal_ledger_writes=0, clickup_writes=0)
    save(HERE / 'RESULT.json', summary)
    assert read(HERE / 'RESULT.json') == summary
    print(pin(HERE / 'RESULT.json'))


if __name__ == '__main__':
    assert len(sys.argv) == 1
    run()

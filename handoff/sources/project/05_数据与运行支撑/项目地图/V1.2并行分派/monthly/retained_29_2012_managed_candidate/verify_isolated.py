"""Actual private children and original read-only B prefix, with production disabled."""
from collections import Counter
import fcntl
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import basis as B
import managed as M

FIXTURE = '''import json, os, sys
from pathlib import Path
path, phase, fail, fd, dev, inode = sys.argv[1:]
assert (os.fstat(int(fd)).st_dev, os.fstat(int(fd)).st_ino) == (int(dev), int(inode))
assert os.environ['OPENBLAS_NUM_THREADS'] == '2'
if fail == 'yes':
    raise SystemExit(9)
Path(path, 'RESULT.json').write_text(json.dumps({'phase':phase,'isolated':True,'pid':os.getpid()}))
'''


def lifecycle(root):
    board = root / 'batch-fixture'
    board.mkdir()
    (root/'managed.py').write_text(FIXTURE)
    with patch.object(B, 'HERE', root), (root/'private-test.lock').open('xb') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(lock.fileno())

        def child(phase, ordinal, *, fail=False):
            parent = board/phase
            parent.mkdir(exist_ok=True)
            a = parent/f'attempt-{ordinal:03d}'
            a.mkdir()
            argv = [sys.executable, '-I', '-B', '-u', str(root/'managed.py'), str(a), phase,
                    'yes' if fail else 'no', str(lock.fileno()), str(st.st_dev), str(st.st_ino)]
            return M.supervise(a, phase, argv, {'isolated': True}, lock.fileno())

        def expect_pending(fn, prefix):
            try:
                fn()
            except M.Pending as error:
                B.need(str(error).startswith(prefix), 'WRONG_ISOLATED_PENDING:' + str(error))
                return str(error)
            raise AssertionError('MISSING_ISOLATED_PENDING:' + prefix)

        B.need(M.choose(board, None) == ('H1_03', 1), 'FIRST_FRESH_FIXTURE_A')
        first = child('H1_03', 1)
        failed = child('H1_04', 1, fail=True)
        fail_seen = expect_pending(lambda: M.choose(board, None), 'PRESERVED_NATIVE_NONZERO_EXPLICIT_RETRY_REQUIRED:H1_04:9')
        wait_b = expect_pending(lambda: M.actual_successes(board), 'WAIT_FOR_ALL_12_ACTUAL_A92_BLOCK_WAITS:H1_04')
        fail_pin = B.pin(board/'H1_04/attempt-001/WAIT.json')
        B.need(M.choose(board, 'H1_04') == ('H1_04', 2) and first['exit'] == 0 and failed['exit'] == 9,
               'ONLY_FAILED_BLOCK_RETRY_ORDINAL')
        second = child('H1_04', 2)
        for tag in B.TAGS[2:]:
            B.need(M.choose(board, None) == (tag, 1), 'EXACT_FROZEN_SERIAL_ORDER')
            B.need(child(tag, 1)['exit'] == 0, 'PRIVATE_SERIAL_SUBPROCESS_EXIT')
        B.need(M.choose(board, None) == ('B', 1) and second['exit'] == 0 and B.pin(Path(fail_pin['path'])) == fail_pin,
               'FIXTURE_B_GATE_AND_PRESERVE_ACTUAL_FAILED_WAIT')
        B.need(set(M.actual_successes(board)) == set(B.TAGS) and child('B', 1)['exit'] == 0,
               'B_FIXTURE_CHILD_ONLY_AFTER_ALL_A')
        repeat = M.choose(board, None)
        B.need(repeat is None, 'ALREADY_COMPLETE_MUST_NOT_START_MORE')
        unknown = root/'batch-unknown'
        (unknown/'H1_03/attempt-001').mkdir(parents=True)
        pending = expect_pending(lambda: M.choose(unknown, None), 'UNKNOWN_ATTEMPT_STATE_PRESERVE:')
        return {'child_processes_with_private_inherited_fd': 14, 'actual_failed_wait': fail_pin,
                'refusal_without_retry': fail_seen, 'refusal_to_start_B': wait_b,
                'unknown_preserved': pending, 'one_explicit_retry_passed': True,
                'B_fixture_exit': 0, 'repeat_additional_children': 0}


def actual_prefix(root):
    B.audit('B')
    item = B.report()
    originals, _ = B.resolved(item)
    ready = B.R.checked(item['original_B_ready'])
    for ref in ready['files']:
        B.R.ALLOW_BODY.add(Path(ref['path']))
    case = item['case']
    relocation = B.Original.retained(case, originals)
    B.Original.PREFIX.ALLOW_BODY = B.R.ALLOW_BODY
    prefix = B.Original.PREFIX.compare_prefix(case, originals, relocation)
    B.need(prefix['structural_keys_read'] == 3660 and prefix['expected_annual_samples'] == 1464
           and prefix['sample_keys_compared'] == 610 and prefix['sample_keys_missing'] == 854
           and prefix['samples_by_part'] == {'H1_01': 366, 'H1_02': 244}
           and not prefix['structural_differences'] and not prefix['sample_differences'],
           'ORIGINAL_B_PREFIX_OR_FROZEN_FULL_SAMPLE_AXIS_DRIFT')
    runner, missing = B.Original.approved_next_blocks(originals, relocation[1], relocation[3])
    template = B.Original.load(B.Original.SOURCE54/'compute.py', '_29_private_frozen_dispatch_probe')
    B.R.HERE = B.HERE
    dispatches = {}
    for tag in B.TAGS:
        path = root/'dispatches'/tag
        path.mkdir(parents=True)
        template.TAGS = (tag,)
        function, ref = template.candidate_dispatch(runner, originals[5]['code']['launcher'], relocation[2], path)
        B.need(function.__globals__['MISSING_BLOCKS'] == {tag} and missing[tag] == item['missing_parts'][tag],
               'COMPILED_ORIGINAL_A92_SINGLE_BLOCK_SCOPE_DRIFT')
        dispatches[tag] = ref
    return {'actual_original_B_prefix': prefix,
            'compiled_original_per_block_A_dispatches_not_run': dispatches,
            'actual_original_A_retained_states': relocation[0]['states'],
            'original_B_full_expected_axis_read': 1464, 'B_new_production_samples_not_yet_compared': 854,
            'actual_native_prepared_price_bodies_opened': 0, 'production_lock_opened': False}


def main():
    name, = sys.argv[1:]
    B.need(name.startswith('private_verify_'), 'PRIVATE_VERIFICATION_LABEL_REQUIRED')
    out = B.member(B.HERE, name)
    out.mkdir()
    lifecycle_result = lifecycle(out)
    actual = actual_prefix(out)
    B.R.record(out/'RESULT.json', {'status': 'PASS_MANAGED_PRIVATE_LIFECYCLE_AND_ACTUAL_ORIGINAL_B_PREFIX',
                                   'private_lifecycle': lifecycle_result} | actual)
    print(json.dumps({'status': 'PASS_MANAGED_PRIVATE_LIFECYCLE_AND_ACTUAL_ORIGINAL_B_PREFIX',
                      'private_subprocess_count': 14, 'actual_old_fixed_samples_passed': 610,
                      'actual_full_expected_sample_axis': 1464, 'actual_B_new_samples_pending': 854}))


if __name__ == '__main__':
    raise SystemExit(main())

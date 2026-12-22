"""Run the fixed 12 A92 block attempts and original B under the coordinator lease."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import basis as B

R, need = B.R, B.need
PHASES = (*B.TAGS, 'B')
CAPS = {**dict.fromkeys(B.TAGS, 2 << 30), 'B': 1 << 30}


class Pending(RuntimeError):
    pass


def publish(path, value):
    raw = (json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + '\n').encode()
    with NamedTemporaryFile(dir=path.parent) as tmp:
        tmp.write(raw)
        tmp.flush()
        os.fsync(tmp.fileno())
        os.link(tmp.name, path)
    return B.pin(path)


def latest(board, phase):
    directory = board / phase
    if not directory.is_dir():
        return None
    children = sorted(directory.iterdir())
    need(all(d.is_dir() and d.resolve() == d and d.name == f'attempt-{i:03d}'
             for i, d in enumerate(children, 1)), 'FOREIGN_OR_GAPPED_ATTEMPT_OWNER:' + phase)
    if not children:
        return None
    try:
        for previous in children[:-1]:
            need(read_wait(previous, phase)['exit'] != 0, 'ATTEMPT_AFTER_PRIOR_SUCCESS:' + phase)
        attempt = children[-1]
        end = read_wait(attempt, phase)
    except FileNotFoundError as error:
        raise Pending('UNKNOWN_ATTEMPT_STATE_PRESERVE:' + str(error.filename)) from error
    return end | {'attempt': attempt, 'ordinal': len(children)}


def read_wait(attempt, phase):
    wait = B.pin(attempt / 'WAIT.json')
    end = R.checked(wait)
    need(end['phase'] == phase and type(end['exit']) is int and end['source'] == 'ACTUAL_PARENT_WAIT',
         'ACTUAL_SUPERVISOR_CHILD_WAIT_REQUIRED')
    for key, name in (('launch', 'LAUNCH.json'), ('stdout', 'stdout.log'), ('stderr', 'stderr.log')):
        need(B.verify(end[key]) == attempt / name, 'EXACT_ATTEMPT_OWNER:' + name)
    launch = R.checked(end['launch'])
    need(launch['pid'] == end['pid'] and launch['phase'] == phase
         and B.verify(launch['intent']) == attempt / 'INTENT.json', 'ACTUAL_ATTEMPT_PID_AND_INTENT_JOIN')
    intent = R.checked(launch['intent'])
    need(intent['command'][:5] == [sys.executable, '-I', '-B', '-u', str(B.HERE/'managed.py')]
         and intent['phase'] == phase and intent['attempt'] == str(attempt), 'ORIGINAL_CANDIDATE_NATIVE_ARGV')
    if end['exit'] == 0:
        need(end['reason'] is None and B.verify(end['result']) == attempt / 'RESULT.json', 'SUCCESS_WITH_EXACT_OUTPUT_REQUIRED')
    return end | {'wait': wait}


def actual_successes(board):
    successes = {}
    for tag in B.TAGS:
        entry = latest(board, tag)
        if entry is None or entry['exit']:
            raise Pending('WAIT_FOR_ALL_12_ACTUAL_A92_BLOCK_WAITS:' + tag)
        successes[tag] = {key: entry[key] for key in ('pid', 'result', 'wait')}
    return successes


def choose(board, retry):
    for index, phase in enumerate(PHASES):
        last = latest(board, phase)
        if last is None or last['exit']:
            need(not any((board/name).exists() for name in PHASES[index+1:]),
                 'NO_SUCCESSOR_ARTIFACTS_WHILE_EARLIER_PHASE_UNRESOLVED:' + phase)
        if last is None:
            need(retry is None, 'RETRY_REQUIRES_ACTUAL_SAME_PHASE_FAILURE')
            return phase, 1
        if last['exit']:
            if retry != phase:
                raise Pending('PRESERVED_NATIVE_NONZERO_EXPLICIT_RETRY_REQUIRED:' + phase + ':' + str(last['exit']))
            return phase, last['ordinal'] + 1
    need(retry is None, 'ALREADY_PASSED_PRESERVE')
    return None


def group_rss(pid):
    view = subprocess.run(['/bin/ps', '-axo', 'pgid=,rss='], capture_output=True, text=True, timeout=3, check=True)
    return sum(int(rss) * 1024 for pgid, rss in (line.split() for line in view.stdout.splitlines()) if int(pgid) == pid)


def supervise(attempt, phase, command, binding, lock_fd, *, monitor=group_rss):
    intent = publish(attempt/'INTENT.json', {'phase': phase, 'command': command, 'grant': binding,
                                          'attempt': str(attempt), 'at': B.now().isoformat()})
    environment = os.environ | dict.fromkeys(('OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS', 'MKL_NUM_THREADS', 'NUMEXPR_NUM_THREADS'), '2')
    stdout, stderr = attempt/'stdout.log', attempt/'stderr.log'
    timer, peak, reason = time.monotonic(), 0, None
    with stdout.open('xb') as out, stderr.open('xb') as err, subprocess.Popen(
        command, cwd=B.Original.ROOT, stdout=out, stderr=err, start_new_session=True,
        env=environment, pass_fds=(lock_fd,),
    ) as child:
        try:
            launch = publish(attempt/'LAUNCH.json', {'phase': phase, 'pid': child.pid, 'intent': intent,
                                                     'at': B.now().isoformat()})
            while child.poll() is None:
                peak = max(peak, monitor(child.pid))
                if peak >= CAPS[phase] or time.monotonic() - timer >= 3600:
                    reason = 'PRIVATE_GROUP_RSS_CAP' if peak >= CAPS[phase] else 'NATIVE_TIMEOUT'
                    break
                time.sleep(0.2)
        except (OSError, subprocess.SubprocessError, KeyboardInterrupt) as error:
            reason = 'SUPERVISOR_INTERRUPTED:' + str(error)
        finally:
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
        rc = child.wait()
    result = attempt/'RESULT.json'
    if rc == 0 and (not result.is_file() or reason is not None):
        reason = reason or 'NATIVE_SUCCESS_WITHOUT_RESULT'
    end = {'source': 'ACTUAL_PARENT_WAIT', 'phase': phase, 'pid': child.pid, 'exit': rc, 'reason': reason,
           'launch': launch, 'stdout': B.pin(stdout), 'stderr': B.pin(stderr), 'peak_group_rss_sampled': peak,
           'rss_limit': CAPS[phase], 'elapsed': time.monotonic() - timer,
           'result': B.pin(result) if result.is_file() else None, 'at': B.now().isoformat()}
    publish(attempt/'WAIT.json', end)
    need(rc != 0 or reason is None, 'PRESERVED_NATIVE_ZERO_WITH_SUPERVISORY_FAILURE')
    return end


def receipt(board):
    successes = actual_successes(board)
    b = latest(board, 'B')
    if b is None or b['exit']:
        raise Pending('WAIT_FOR_ACTUAL_ORIGINAL_FULL_B_WAIT')
    comparison = R.checked(b['result'])
    need(comparison['status'] == 'ORIGINAL_B_29_2012_WHOLE_YEAR_PASSED_MULTI_OWNER_CANDIDATE_ONLY'
         and comparison['new_A_actual_waits'] == {tag: row['wait'] for tag, row in successes.items()}
         and comparison['structure'] == {'retained': 3660, 'recovered': 19764, 'total': 23424}
         and comparison['fixed_samples'] == {'retained': 610, 'recovered': 854, 'total': 1464}
         and comparison['tolerance'] == {'abs': 1e-12, 'rel': 1e-10}
         and comparison['official_B_receipt'] is False and comparison['formal_credit'] == 0,
         'ORIGINAL_B_CANDIDATE_BINDING_DRIFT')
    return {'status': 'MONTH29_2012_ALL_TARGETS_CANDIDATE_ONLY', 'scope': B.Original.SCOPE,
            'old_real_terminal': comparison['old_real_terminal'], 'old_A_native_exit': -15,
            'old_A_supervisor_exit': 143, 'structural_keys': comparison['structure'],
            'original_fixed_B_samples': comparison['fixed_samples'], 'owner_count': 13,
            'actual_A': successes, 'actual_B_wait': b['wait'], 'actual_B_report': b['result'],
            'coordinator_same_inode_release_pending_required_for_later_adoption': True,
            'official_B_receipt': False, 'formal_credit': 0, 'formal_written': False}


def work(args, board):
    ref, lock = B.grant(args.grant, args.grant_sha256, args.lock_fd, board)
    if args.action == 'worker':
        need(args.phase in PHASES and args.attempt.parent == board/args.phase and args.attempt.resolve() == args.attempt,
             'EXACT_OWNED_WORKER_ATTEMPT')
        intent = R.doc(args.attempt/'INTENT.json')
        need(intent['grant'] == ref and intent['phase'] == args.phase, 'REAL_PARENT_INTENT_REQUIRED')
        if args.phase == 'B':
            from compare import compare
            compare(args.attempt, actual_successes(board))
        else:
            from compute import compute
            compute(board, args.attempt, args.phase)
        return {'status': 'NATIVE_WORKER_COMPLETE_CANDIDATE_ONLY'}
    B.custody(B.report())
    board.mkdir(exist_ok=True)
    with (board/'coordinator_private.lock').open('a+b') as mutex:
        fcntl.flock(mutex, fcntl.LOCK_EX | fcntl.LOCK_NB)
        request = board/'BINDING.json'
        binding = {'scope': B.Original.SCOPE, 'lock': lock, 'prefix': B.pin(B.REPORT),
                   'release': B.pin(B.HERE/'RELEASE.json'), 'phases': PHASES}
        comparable = binding | {'phases': list(PHASES)}
        if request.exists():
            need(R.doc(request) == comparable, 'PRESERVED_DIFFERENT_BOARD_CUSTODY')
        else:
            publish(request, comparable)
        retry = args.retry
        while phase_attempt := choose(board, retry):
            B.grant(args.grant, args.grant_sha256, args.lock_fd, board)
            phase, ordinal = phase_attempt
            retry = None
            parent = B.member(board, phase)
            parent.mkdir(exist_ok=True)
            attempt = B.member(parent, f'attempt-{ordinal:03d}')
            attempt.mkdir()
            command = [sys.executable, '-I', '-B', '-u', str(B.HERE/'managed.py'), 'worker', '--board', board.name,
                       '--grant', str(args.grant), '--grant-sha256', args.grant_sha256, '--lock-fd', str(args.lock_fd),
                       '--phase', phase, '--attempt', str(attempt)]
            ended = supervise(attempt, phase, command, ref, args.lock_fd)
            if ended['exit']:
                raise Pending('ACTUAL_FAILED_NATIVE_PRESERVE:' + phase + ':' + str(ended['exit']))
        produced = receipt(board)
        result = board/'RECOVERY_CANDIDATE.json'
        if result.is_file():
            need(R.doc(result) == produced, 'DIFFERENT_FINAL_CANDIDATE_PRESERVE')
        else:
            publish(result, produced)
        return produced


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=('preflight', 'resume', 'worker', 'readback'))
    p.add_argument('--board')
    p.add_argument('--grant', type=Path)
    p.add_argument('--grant-sha256')
    p.add_argument('--lock-fd', type=int)
    p.add_argument('--phase')
    p.add_argument('--attempt', type=Path)
    p.add_argument('--retry', choices=PHASES)
    args = p.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, 'EXACT_ISOLATED_PYTHON_REQUIRED')
    if args.action == 'preflight':
        B.audit('metadata')
        return B.prepare()
    need(re.fullmatch(r'batch-[a-z0-9_-]{1,40}', args.board or '') is not None,
         'EXACT_NEW_CANDIDATE_BOARD_NAME_REQUIRED')
    board = B.member(B.HERE, args.board)
    if args.action == 'readback':
        B.audit('metadata')
        return receipt(board)
    return work(args, board)


if __name__ == '__main__':
    try:
        value, code = main(), 0
    except Pending as err:
        value, code = {'status': 'PENDING_PRESERVE', 'reason': str(err)}, 75
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as err:
        value, code = {'status': 'REFUSED_PRESERVE', 'reason': str(err)}, 2
    print(json.dumps(value, ensure_ascii=False))
    raise SystemExit(code)

"""Exercise inherited flock custody with synthetic short-lived processes only."""

import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time


SCRIPT = Path(__file__).resolve()
TIMEOUT = 12
PRIVATE_LEASE = "synthetic_flock"


def emit(path, data):
    pending = path.with_suffix(".tmp")
    with pending.open("x", encoding="utf-8") as stream:
        json.dump(data, stream)
        stream.flush()
        os.fsync(stream.fileno())
    os.link(pending, path)
    pending.unlink()


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def wait_for(path):
    deadline = time.monotonic() + TIMEOUT
    while not path.is_file():
        if time.monotonic() >= deadline:
            raise TimeoutError(path)
        time.sleep(0.02)


def observe_private_fd(root, fd):
    inherited = os.fstat(fd)
    named = (root / PRIVATE_LEASE).stat()
    assert (inherited.st_dev, inherited.st_ino) == (named.st_dev, named.st_ino)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return dict(pid=os.getpid(), ppid=os.getppid(), fd=fd, device=inherited.st_dev, inode=inherited.st_ino)


def synthetic_phase(attempt_path, fd, mode, prefix_hash):
    owner = attempt_path.parent
    identity = observe_private_fd(owner.parent, fd)
    prefix = owner / "prefix.json"
    if mode == "recover":
        if digest(prefix) != prefix_hash:
            return 22
    else:
        emit(prefix, dict(owner=owner.name, test_value=1))

    emit(attempt_path / "phase.json", dict(**identity, ready_at=time.monotonic(),
                                         mode=mode, prefix_sha256=digest(prefix)))
    if mode == "fail":
        wait_for(owner.parent / "allow_failed_exit")
        return 17
    if mode == "hold":
        wait_for(owner.parent / "allow_survivor_exit")
    emit(owner / "complete.json", dict(owner=owner.name, prefix_sha256=digest(prefix), value=2))
    return 0


def supervise_lane(attempt_path, fd, mode, prefix_hash):
    identity = observe_private_fd(attempt_path.parent.parent, fd)
    child = subprocess.Popen(
        [sys.executable, "-B", str(SCRIPT), "phase", str(attempt_path), str(fd), mode, prefix_hash],
        pass_fds=(fd,),
    )
    try:
        code = child.wait(timeout=TIMEOUT + 1)
    except subprocess.TimeoutExpired:
        child.kill()
        code = child.wait()
    emit(attempt_path / "exit.json", dict(**identity, child_pid=child.pid, child_exit=code,
                                        exited_at=time.monotonic(), source="OWN_SUBPROCESS_WAIT"))
    return code


def fresh_opener(root, expected_exit):
    result = subprocess.run([sys.executable, "-B", str(SCRIPT), "observe", str(root)],
                            timeout=TIMEOUT, check=False)
    assert result.returncode == expected_exit
    return result.returncode


def open_fresh(root):
    with (root / PRIVATE_LEASE).open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
    return 0


def launch_lane(root, owner_name, attempt, fd, mode, prefix_hash=""):
    path = root / owner_name / attempt
    path.mkdir(parents=True)
    child = subprocess.Popen(
        [sys.executable, "-B", str(SCRIPT), "lane", str(path), str(fd), mode, prefix_hash],
        pass_fds=(fd,),
    )
    return path, child


def prove(root):
    alive = []
    try:
        with (root / PRIVATE_LEASE).open("a") as leader:
            fd = leader.fileno()
            expected = observe_private_fd(root, fd)
            first, failing = launch_lane(root, "alpha", "attempt_1", fd, "fail")
            second, surviving = launch_lane(root, "beta", "attempt_1", fd, "hold")
            alive.extend([failing, surviving])
            for path in (first, second):
                wait_for(path / "phase.json")
            first_phase = read(first / "phase.json")
            second_phase = read(second / "phase.json")
            assert failing.poll() is None and surviving.poll() is None
            during_overlap = fresh_opener(root, 75)
            (root / "allow_failed_exit").touch()
            assert failing.wait(timeout=TIMEOUT) == 17
            failed = read(first / "exit.json")
            assert not (first.parent / "complete.json").exists()
            assert surviving.poll() is None
            # Deliberately drop the synthetic leader first to inspect last-holder behavior.
        after_leader_closed = fresh_opener(root, 75)
        (root / "allow_survivor_exit").touch()
        assert surviving.wait(timeout=TIMEOUT) == 0
        succeeded = read(second / "exit.json")
        after_last_holder = fresh_opener(root, 0)
        assert max(first_phase["ready_at"], second_phase["ready_at"]) < failed["exited_at"]
        for phase, supervisor, task in (
            (first_phase, failed, failing), (second_phase, succeeded, surviving)
        ):
            assert phase["pid"] == supervisor["child_pid"]
            assert phase["ppid"] == supervisor["pid"] == task.pid
            assert supervisor["ppid"] == expected["pid"]
            assert all(phase[k] == supervisor[k] == expected[k] for k in ("device", "inode", "fd"))
        assert failed["child_exit"] == 17 and succeeded["child_exit"] == 0
        failed_hash = digest(first / "exit.json")
        prefix_hash = digest(first.parent / "prefix.json")
        previous_success_hash = digest(second.parent / "complete.json")
        with (root / PRIVATE_LEASE).open("a") as leader:
            recovery_fd = leader.fileno()
            observe_private_fd(root, recovery_fd)
            bad_path, refused = launch_lane(root, "alpha", "attempt_2", recovery_fd, "recover", "wrong")
            alive.append(refused)
            assert refused.wait(timeout=TIMEOUT) == 22
            assert not (first.parent / "complete.json").exists()
            good_path, recovered = launch_lane(root, "alpha", "attempt_3", recovery_fd, "recover", prefix_hash)
            alive.append(recovered)
            assert recovered.wait(timeout=TIMEOUT) == 0
        assert digest(first / "exit.json") == failed_hash
        assert digest(first.parent / "prefix.json") == prefix_hash
        assert read(first.parent / "complete.json")["prefix_sha256"] == prefix_hash
        assert digest(second.parent / "complete.json") == previous_success_hash
        assert sorted(p.name for p in second.parent.glob("attempt_*")) == ["attempt_1"]
        after_recovery = fresh_opener(root, 0)
        return dict(status="SYNTHETIC_PROCESS_AND_LEASE_PROOF_PASSED",
                    production_lock_opened=False, factor_started=False, formal_credit=0,
                    leader=expected, phase_overlap_seconds_until_failure=(
                        failed["exited_at"] - max(first_phase["ready_at"], second_phase["ready_at"])
                    ), first_phase=first_phase, second_phase=second_phase,
                    early_failure=failed, surviving_lane=succeeded,
                    outsiders=dict(during_overlap=during_overlap, after_leader_closed=after_leader_closed,
                                   after_last_holder=after_last_holder, after_recovery=after_recovery),
                    recovery=dict(drift_refusal=read(bad_path / "exit.json"),
                                  success=read(good_path / "exit.json"),
                                  failed_receipt_preserved=True, prefix_preserved=True,
                                  successful_sibling_reused=True, prefix_sha256=prefix_hash))
    finally:
        for child in alive:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=TIMEOUT)


if __name__ == "__main__":
    role, *args = sys.argv[1:]
    if role == "observe":
        raise SystemExit(open_fresh(Path(args[0])))
    if role in {"lane", "phase"}:
        action = supervise_lane if role == "lane" else synthetic_phase
        root, number, phase, digest_arg = args
        raise SystemExit(action(Path(root), int(number), phase, digest_arg))
    assert role == "probe" and not args and __debug__
    with tempfile.TemporaryDirectory(prefix="price265_private_probe_", dir=SCRIPT.parent) as temp:
        evidence = prove(Path(temp))
    print(json.dumps(evidence, indent=2))

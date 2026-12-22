"""Bind the original fiscal session's successful wait to a positive lock release."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys

from run_pair import A, RUN, SCOPE


HOME = Path(__file__).resolve().parent
LAUNCH = HOME / "MODERATOR_PARENT_LAUNCH_OBSERVATION.json"
WAIT = HOME / "MODERATOR_PARENT_WAIT.json"
PROBE = HOME / "MODERATOR_LOCK_RELEASE_PROBE.json"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def openers(lock):
    cmd = ["/usr/sbin/lsof", "-t", str(lock)]
    result = subprocess.run(cmd, text=True, capture_output=True, timeout=8)
    assert result.returncode in (0, 1) and not result.stderr, result.stderr
    return [int(line) for line in result.stdout.splitlines()]


def write_once(path, value):
    with path.open("x", encoding="utf-8") as file:
        file.write(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    assert A.read(path) == value


def record(terminal_path):
    original = A.read(LAUNCH)
    admitted = A.read(RUN / "admission.json")
    compute = A.read(RUN / "compute.identity.json")
    supervisor = compute["ppid"]
    identity = original["processes"][str(supervisor)]["identity"]
    assert original["scope"] == SCOPE and original["source"] == "LIVE_PROCESS_IDENTITY_AND_OPEN_LOCK_READBACK"
    assert original["processes"][str(compute["pid"])]["identity"] == [compute["pid"], compute["start_identity"]]
    assert compute["staged_sha256"] == admitted["staged"]["sha256"]
    assert A.process_identity(supervisor) != tuple(identity), "Original supervisor still live"

    terminal = A.read(terminal_path)
    assert terminal["session_id"] == original["work_session_id"] == 98867
    assert terminal["exit_code"] == 0 and terminal["chunk_id"]
    finish = datetime.fromisoformat(terminal["observed_at"])
    assert finish <= datetime.now(timezone.utc)
    phases = {}
    for name in ("compute", "check"):
        path = RUN / f"{name}.exit.json"
        phase = A.read(path)
        assert phase["source"] == "OWN_SUBPROCESS_WAIT" and phase["exit_code"] == 0 and phase["sqlite_written"] is False
        assert datetime.fromisoformat(phase["at"]) <= finish
        phases[name] = A.pin(path)
    completion = RUN / "final_live_readback.json"
    assert A.read(completion) == admitted["readback"]
    lock = A.HEAVY
    known = lock.stat()
    assert str(lock) == original["lock"]["path"]
    assert (known.st_dev, known.st_ino) == (admitted["lock_device"], admitted["lock_inode"])
    assert known.st_ino == original["lock"]["inode"]

    if WAIT.is_file():
        previous = A.read(WAIT)
        assert previous["work_session"] == A.pin(terminal_path) and previous["identity"] == identity
    else:
        write_once(WAIT, dict(pid=supervisor, identity=identity, exit_code=0, source="OWN_SUBPROCESS_WAIT",
                              exited_at=finish.isoformat(), work_session=A.pin(terminal_path),
                              command=shlex.split(original["processes"][str(supervisor)]["ps"])[1:],
                              phases=phases, completion=A.pin(completion)))
    if PROBE.is_file():
        witness = A.read(PROBE)
        assert witness["native_parent_wait"] == A.pin(WAIT)
        return witness
    assert not openers(lock), "Another process retains the shared descriptor"
    with lock.open("rb") as lease:
        descriptor = os.fstat(lease.fileno())
        assert (descriptor.st_dev, descriptor.st_ino) == (known.st_dev, known.st_ino)
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        start = utc_now()
    closed = utc_now()
    others = openers(lock)
    assert not others, "A process acquired the shared descriptor before verification"
    witness = dict(pid=os.getpid(), path=str(lock), device=known.st_dev, inode=known.st_ino,
                   method="EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", acquired=True, closed=True,
                   acquired_at=start, closed_at=closed, observed_other_openers_after_close=others,
                   native_parent_wait=A.pin(WAIT))
    write_once(PROBE, witness)
    return witness


if __name__ == "__main__":
    print(json.dumps(record(Path(sys.argv[1]).resolve()), ensure_ascii=False))

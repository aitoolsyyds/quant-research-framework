"""Recover month 29/2012 in the original production order after Wave28."""

from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = next(path for path in LANES.parents if path.name == "量化研究")
ADOPTION = LANES / "fiscal/wave28_next_frozen_candidate/adoption_candidate"
PRIOR = ADOPTION / "controller_actual_formal_watch_001"
LOCK = LANES / "v12-heavy.lock"
AUDIT = HERE / "controller_after_wave28_001"
BOARD = HERE / "batch-after-wave28-001"
ENTRY = HERE / "managed.py"
CHAT = "REF_REDACTED"
SCOPE = "month61.29.2012"
MANIFEST = "7f055632e38df2be2bf3489a8aedffc11093ed4eb877a8ec07d1ec30463a7d6c"


def need(condition, message):
    if not condition:
        raise ValueError(message)


def now():
    return datetime.now(timezone.utc)


def read(artifact):
    return json.loads(artifact.read_bytes())


def pin(artifact):
    body = artifact.read_bytes()
    return {"path": str(artifact), "bytes": len(body), "sha256": sha256(body).hexdigest()}


def valid(ref):
    return pin(Path(ref["path"])) == ref


def seal(artifact, value):
    with artifact.open("x", encoding="utf-8") as target:
        json.dump(value, target, ensure_ascii=False, indent=2)
        target.write("\n")
        target.flush()
        os.fsync(target.fileno())
    need(read(artifact) == value, "Receipt did not read back")
    return pin(artifact)


def identity(pid):
    result = subprocess.run(["/bin/ps", "-p", str(pid), "-o", "lstart=,ppid="],
                            text=True, capture_output=True, check=False)
    return result.stdout.strip()


def candidate():
    release = pin(HERE / "RELEASE.json")
    data = read(HERE / "RELEASE.json")
    need(release["sha256"] == MANIFEST and data["scope"] == SCOPE
         and data["formal_credit"] == 0 and all(valid(ref) for ref in data["runtime_sources"].values()),
         "Monthly candidate or runtime files changed")
    return release, data["ordered_blocks"]


def wait_for_accepted_fiscal(owner):
    before = identity(owner)
    until = time.monotonic() + 14400
    projection = PRIOR / "RESULT.json"
    while not projection.is_file():
        if (PRIOR / "FAILURE.json").is_file() or not before or identity(owner) != before:
            if projection.is_file():
                break
            raise ValueError("Fiscal formal watcher stopped. Preserve its original receipts.")
        need(time.monotonic() < until, "Fiscal formal watcher remains active")
        time.sleep(10)
    terminal = read(projection)
    final_path = ADOPTION / "FINAL_READBACK.json"
    need(terminal["status"] == "WAVE28_ACTUAL_FORMAL132_RECEIPT_READ_BACK"
         and terminal["totals"] == [132, 50920974] and terminal["final"] == pin(final_path),
         "Original fiscal formal receipt does not match")
    accepted = read(final_path)
    need(accepted["status"] == "WAVE28_FISCAL132_READBACK" and valid(accepted["same_inode_release"])
         and valid(accepted["post_wait"]) and all(valid(ref) for ref in accepted["formal_books"].values()),
         "Original fiscal final or current books changed")
    release = read(Path(accepted["same_inode_release"]["path"]))
    need(release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True,
         "Fiscal predecessor still owns the production lock")
    return terminal["final"], accepted["same_inode_release"], {k: release[k] for k in ("path", "device", "inode")}


def run(label, *args, inherited_fd=None):
    argv = [sys.executable, "-I", "-B", "-u", str(ENTRY), *args]
    out, err = (AUDIT / (label + suffix) for suffix in (".stdout", ".stderr"))
    descriptors = () if inherited_fd is None else (inherited_fd,)
    with out.open("xb") as stdout, err.open("xb") as stderr, subprocess.Popen(
            argv, cwd=PROJECT, stdout=stdout, stderr=stderr, pass_fds=descriptors, start_new_session=True) as child:
        launch = seal(AUDIT / (label + ".LAUNCH.json"), {"at": now().isoformat(), "pid": child.pid, "argv": argv})
        exit_code = child.wait()
    wait = seal(AUDIT / (label + ".WAIT.json"), {"source": "ACTUAL_OWNER_SUBPROCESS_WAIT",
                "at": now().isoformat(), "pid": child.pid, "exit": exit_code, "launch": launch,
                "stdout": pin(out), "stderr": pin(err)})
    need(exit_code == 0, "Monthly original " + label + " exited " + str(exit_code) + ". Preserve the attempt.")
    return read(out), wait


def observed_lock(fd):
    held = os.fstat(fd)
    return {"path": str(LOCK), "device": held.st_dev, "inode": held.st_ino}


def recover(release, blocks, parent):
    previous, previous_release, inode = wait_for_accepted_fiscal(parent)
    need(candidate() == (release, blocks) and not BOARD.exists(), "Unexpected monthly candidate or board owner")
    preflight, _ = run("01-current-preflight", "preflight")
    exit_ref = preflight["old_A_actual_exit"]
    need(valid(exit_ref), "Original partial monthly A exit receipt changed")
    previous_A = read(Path(exit_ref["path"]))
    need(preflight["status"] == "EXACT_12_MISSING_BLOCKS_AND_ORIGINAL_B_PRESERVED"
         and preflight["scope"] == SCOPE and list(preflight["blocks"]) == blocks
         and preflight["expected_lock"] == inode
         and (previous_A["native_exit"], previous_A["supervisor_exit"]) == (-15, 143),
         "Fresh monthly preflight differs from the released scope")
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fd = lease.fileno()
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        need(observed_lock(fd) == inode, "Production inode changed")
        started = now()
        acquired = seal(AUDIT / "ORIGINAL_ACQUISITION.json", {
            "source": "ACTUAL_COORDINATOR_PRODUCTION_LOCK_ACQUISITION", "pid": os.getpid(),
            "scope": SCOPE, "board": str(BOARD), "lock": inode, "at": started.isoformat(),
            "fiscal_formal": previous, "previous_same_inode_release": previous_release})
        grant_path = HERE / "CONTROLLER_GRANT_AFTER_WAVE28_001.json"
        grant = seal(grant_path, {"status": "COORDINATOR_SCOPE_GRANT_MONTH29_2012_RECOVERY",
                     "issuer_chat": CHAT, "scope": SCOPE, "board": str(BOARD), "prefix": preflight["prefix"],
                     "release": release, "blocks": blocks, "allow_candidate_B": True,
                     "allow_formal_write": False, "formal_credit": 0, "lock": inode,
                     "actual_coordinator_acquisition": acquired, "not_before": started.isoformat(),
                     "expires_at": (started + timedelta(minutes=90)).isoformat()})
        observed, wait = run("02-original-monthly-resume", "resume", "--board", BOARD.name,
                             "--grant", str(grant_path), "--grant-sha256", grant["sha256"],
                             "--lock-fd", str(fd), inherited_fd=fd)
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as probe:
        fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        need(observed_lock(probe.fileno()) == inode, "Monthly released a different production inode")
    closed = seal(AUDIT / "SAME_INODE_RELEASE.json", {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                  "lock": inode, "acquired": True, "closed": True, "at": now().isoformat(),
                  "acquisition": acquired, "actual_parent_wait": wait})
    independent, readback = run("03-original-monthly-readback", "readback", "--board", BOARD.name)
    need(independent == observed == read(BOARD / "RECOVERY_CANDIDATE.json")
         and independent["status"] == "MONTH29_2012_ALL_TARGETS_CANDIDATE_ONLY"
         and independent["structural_keys"] == {"retained": 3660, "recovered": 19764, "total": 23424}
         and independent["original_fixed_B_samples"] == {"retained": 610, "recovered": 854, "total": 1464}
         and independent["formal_credit"] == 0 and independent["formal_written"] is False,
         "Monthly readback did not reproduce the complete year")
    return seal(AUDIT / "RESULT.json", {"status": "MONTH29_2012_ACTUAL_RECOVERED_CANDIDATE_READ_BACK",
                "at": now().isoformat(), "fiscal_formal": previous, "native": pin(BOARD / "RECOVERY_CANDIDATE.json"),
                "actual_parent_wait": wait, "same_inode_release": closed, "original_readback": readback, "formal_credit": 0})


def main():
    release, blocks = candidate()
    if sys.argv[1:] == ["verify"]:
        print(json.dumps({"release": release, "blocks": blocks}, ensure_ascii=False))
        return 0
    need(sys.argv[1:] == ["run"] and os.environ.get("CODEX_THREAD_ID") == CHAT, "Use the original coordinator")
    parent = read(PRIOR / "START.json")["pid"]
    AUDIT.mkdir()
    seal(AUDIT / "START.json", {"at": now().isoformat(), "pid": os.getpid(), "scope": SCOPE,
         "fiscal_formal_owner": parent, "fiscal_formal_identity": identity(parent), "release": release})
    try:
        result = recover(release, blocks, parent)
    except (ValueError, KeyError, OSError, TypeError, subprocess.SubprocessError) as error:
        seal(AUDIT / "FAILURE.json", {"status": "PRESERVE_MONTH29_2012_ACTUAL_STATE",
             "at": now().isoformat(), "reason": str(error)})
        print(str(error), file=sys.stderr)
        return 75
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

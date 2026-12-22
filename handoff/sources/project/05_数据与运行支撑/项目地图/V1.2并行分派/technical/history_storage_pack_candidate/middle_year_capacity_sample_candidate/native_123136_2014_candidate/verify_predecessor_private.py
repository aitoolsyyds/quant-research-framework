"""Exercise the exact predecessor reader and original close routine on exclusive private receipts."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import controller as M

C, P = M.C, M.P
ROOT = Path(mkdtemp(prefix="private-123136-custody-", dir=C.HERE))
START = datetime(2026, 12, 9, tzinfo=timezone.utc)


def at(n):
    return (START + timedelta(seconds=n)).isoformat()


def artifact(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    return C.save(path, data)


def fixture():
    lanes, book = ROOT / "lanes", ROOT / "book"
    lock = lanes / "private.lock"
    lock.parent.mkdir()
    lock.touch()
    info = lock.lstat()
    inode = {"path": str(lock), "device": info.st_dev, "inode": info.st_ino}
    wave = lanes / "wave29"
    adopt, attempt = wave / "adoption_candidate", wave / "managed_candidate/attempt-001"
    board, run = attempt / "controller_launch", attempt / "run-001"
    day, cross = lanes / "day", lanes / "cross"
    dayrel = artifact(day / "managed_pair_candidate/controller_runs/day03-month36-after-cross032-040/SAME_INODE_RELEASE.json",
                      inode | {"acquired": True, "closed": True, "closed_at": at(3)})
    dayref = artifact(day / "controller_after_cross_run_001/RESULT.json",
                      {"status": "DAILY03_MONTH36_NATIVE_AND_FORMAL_READ_BACK", "at": at(4)})
    closed = {"lock": inode, "acquired": True, "closed": True}
    monthrel = artifact(lanes / "month29/SAME_INODE_RELEASE.json", closed | {"closed_at": at(1)})
    crossrel = artifact(cross / "attempt-001/SAME_INODE_RELEASE.json", inode | {"acquired": True, "closed": True, "closed_at": at(2)})
    crossref = artifact(cross / "attempt-001/NATIVE_TERMINAL_READBACK.json",
                       {"status": "ACTUAL_CROSS26_2017_00_032_040_PARENT_AND_AB_SAME_INODE_CLOSED",
                        "same_inode_release": crossrel})
    artifact(cross / "controller_after_actual_month29_001/RESULT.json",
             {"status": "CROSS032_040_ACTUAL_ORIGINAL_A_B_AND_RELEASE_PROVED",
              "terminal": crossref, "same_inode_release": crossrel, "month29_release": monthrel})
    prev = artifact(lanes / "fiscal/wave28_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json",
                    {"status": "PRIVATE_FISCAL132_PREDECESSOR_FIXTURE"})
    prior = {"fiscal132": {"formal": prev}, "month29": {"same_inode_release": monthrel},
             "cross26": {"terminal": crossref, "same_inode_release": crossrel},
             "daily_month": {"outer": dayref, "release": dayrel}}
    stage = artifact(attempt / "STAGING.json", {"scope": P.SCOPE, "predecessors": prior, "shared_lock": inode})
    launch = artifact(board / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": 451, "at": at(5)})
    wait = artifact(board / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": 451, "native_exit": 0,
                    "scope": P.SCOPE, "at": at(10), "launch": launch, "stdout": artifact(board / "native.stdout", {}),
                    "stderr": artifact(board / "native.stderr", {})})
    verification = artifact(attempt / "VERIFICATION.json", {"fixture": True})
    release = artifact(board / "SAME_INODE_RELEASE.json", inode | {
        "native_parent_wait": wait, "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True,
        "closed": True, "production_verification": verification, "acquired_at": at(11), "closed_at": at(12)})
    native = {}
    for role, pid, interval in (("compute", 452, (6, 7)), ("check", 453, (8, 9))):
        phlaunch = artifact(run / f"{role}.launch.json", {"pid": pid})
        phwait = artifact(run / f"{role}.exit.json",
                          {"source": "OWN_SUBPROCESS_WAIT", "exit_code": 0, "pid": pid, "launched": phlaunch})
        identity = artifact(run / f"{role}.identity.json", {"pid": pid})
        native[role] = {"ppid": 451, "pid": pid, "exit_code": 0, "started": at(interval[0]),
                        "exited": at(interval[1]), "wait": phwait, "launch": phlaunch, "identity": identity}
    terminal = artifact(board / "NATIVE_TERMINAL_READBACK.json",
                        {"scope": P.SCOPE, "staging": stage, "published_under_same_inode": inode,
                         "parent_exit_code": 0, "parent_actual_wait": wait, "release": release,
                         "production_verification": verification, "keys": 861516, "fixed_samples": 5832, "native": native})
    native_formal = artifact(adopt / "NATIVE_TERMINAL_READBACK.json", {"production_verification": verification})
    post = adopt / "post-001"
    post_wait = artifact(post / "POST_WAIT.json", {
        "launch": artifact(post / "POST_LAUNCH.json", {"pid": 454}), "pid": 454, "source": "ACTUAL_PARENT_WAIT",
        "scope": P.SCOPE, "role": "FORMAL_FISCAL_POST", "exit": 0, "at": at(14),
        "stdout": artifact(post / "post.stdout", {}), "stderr": artifact(post / "post.stderr", {})})
    event = {"task_id": P.SCOPE, "event": "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1", "at": at(13),
             "accepted_keys": 51782490, "added_keys": 861516, "periods": ["202101", "202102"]}
    books = {n: artifact(book / n, event if n == P.BOOKS[1] else {}) for n in P.BOOKS}
    official = artifact(adopt / "FORMAL_ACCEPTANCE.json", {"actual_native_terminal": native_formal,
                        "status": "PASS_FISCAL_202101_202102_OFFICIAL", "task": P.SCOPE, "keys_this_pair": 861516,
                        "samples_this_pair": 5832, "official_months": 134, "official_keys": 51782490,
                        "formal_index": books[P.BOOKS[0]]})
    final_path = adopt / "FINAL_READBACK.json"
    final = artifact(final_path, {"status": "WAVE29_FISCAL134_READBACK", "scope": P.SCOPE,
                     "formal_receipt": official, "native_readback": terminal, "native_wait": wait, "same_inode_release": release,
                     "post_wait": post_wait, "formal_books": books, "formal_event": event, "at": at(15)})
    with patch.multiple(P, LANES=lanes, LOCK=lock, ADOPT=adopt, ATTEMPT=attempt, BOARD=board,
                        RUN=run, DAY=day, CROSS=cross, MONTH=lanes / "month29", BOOK=book):
        observed = P.validate()
        C.need(observed["official"] == final and observed["same_inode"] == inode, "VALID_PRIVATE_CHAIN_LOST")
        C.need(P.validate() == observed, "READBACK_MUST_BE_REPEATABLE")
        path = board / "SAME_INODE_RELEASE.json"
        data = path.read_bytes()
        path.write_bytes(data.replace(b'"closed":true', b'"closed":null'))
        try:
            P.validate()
        except ValueError as err:
            C.need(str(err).startswith("PIN_CHANGED:"), "PREDECESSOR_DRIFT_MUST_REFUSE")
        else:
            raise ValueError("DRIFT_ACCEPTED")
        path.write_bytes(data)
    return {"private_complete": final, "repeat_identical": True, "changed_release_refused": True}


def release():
    target = ROOT / "actual-private-release"
    target.mkdir()
    lock = target / "private.lock"
    release_driver = M.release_policy()
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    wait = artifact(target / "WAIT.json", {"at": M.now().isoformat()})
    result = artifact(target / "RESULT.json", {"fixture": True})
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        info = os.fstat(fd)
        inode = {"lock": str(lock), "device": info.st_dev, "inode": info.st_ino}
        try:
            release_driver(target, wait, result, inode, lock=lock, budget=0)
        except C.Pending:
            pass
        else:
            raise ValueError("ORIGINAL_RELEASE_MUST_NOT_TAKE_A_BUSY_INODE")
    finally:
        os.close(fd)
    closure = release_driver(target, wait, result, inode, lock=lock, budget=0)
    C.need(release_driver(target, wait, result, inode, lock=lock, budget=0) == closure, "RECORD_REPLAY_MUST_BE_IDENTICAL")
    return {"private_busy_rejected": True, "exclusive_reacquire_after_close": closure, "repeat_identical": True}


if __name__ == "__main__":
    print(json.dumps({"status": "PRIVATE_WAVE29_CUSTODY_AND_ORIGINAL_CLOSURE_VERIFIED",
          "predecessor_fixture": fixture(), "private_native_closure": release(),
          "production_lock_opened": False, "production_started": False}, ensure_ascii=False, indent=2))

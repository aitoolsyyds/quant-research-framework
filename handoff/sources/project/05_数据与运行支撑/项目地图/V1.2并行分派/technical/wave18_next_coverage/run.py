"""Run the two staged PRICE265 jobs after the current fiscal pair completes."""
import fcntl
import json
import os
from pathlib import Path
import sys
import time

import prepare
import run_wave7 as worker

launch = prepare.launch
P = launch.prior
WORK = launch.WORK
FISCAL = WORK.parents[1] / "fiscal/wave19"
PERIODS = ["201904", "201905"]


class Waiting(Exception):
    pass


def bounded_read(reference, expected):
    assert reference["path"] == str(expected)
    prepare.check_pin(reference)
    return P.read(expected)


def fiscal_predecessor(folder, periods, keys):
    scope = "fiscal162." + ".".join(periods)
    home = folder / "production_candidate"
    board = home / "controller_launch"
    lock_release = board / "SAME_INODE_RELEASE.json"
    if not lock_release.is_file():
        wait_path = board / "WAIT.json"
        if wait_path.is_file() and P.read(wait_path)["native_exit"] != 0:
            raise RuntimeError("FISCAL_PARENT_FAILED_PRESERVE_ORIGINAL_ATTEMPT")
        raise Waiting("WAITING_FOR_FISCAL_SAME_INODE_RELEASE")
    release = P.read(lock_release)
    lock = P.LOCK.stat()
    assert (release["path"], release["device"], release["inode"]) == (str(P.LOCK), lock.st_dev, lock.st_ino)
    assert release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
    assert release["acquired"] is release["closed"] is True
    wait = bounded_read(release["native_parent_wait"], board / "WAIT.json")
    proof = bounded_read(release["production_verification"], home / "VERIFICATION.json")
    fiscal_launch = bounded_read(wait["launch"], board / "LAUNCH.json")
    assert wait["scope"] == proof["scope"] == fiscal_launch["scope"] == scope
    assert wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
    assert fiscal_launch["pid"] == wait["pid"]
    assert P.process_identity(wait["pid"]) != tuple(fiscal_launch["identity"])
    assert proof["verification_published_under_shared_flock"] is True
    assert proof["keys"] == keys and proof["prespecified_samples"] == 5832
    assert proof["prespecified_differences"] == 0
    assert set(proof["native"]) == {"compute", "check"}
    assert all(row["exit_code"] == 0 and row["ppid"] == wait["pid"]
               for row in proof["native"].values())

    ledger = launch.CTL / "验收记录.jsonl"
    accepted = [row for row in map(json.loads, ledger.read_bytes().splitlines())
                if row.get("task_id") == scope and row.get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    if not accepted:
        raise Waiting("WAITING_FOR_FISCAL_FORMAL_ACCEPTANCE")
    event, = accepted
    index = P.read(launch.CTL / "自动财报162阶段验收索引_v1.json")["pairs"][scope]
    assert event["periods"] == periods and event["added_keys"] == index["structure_keys"] == keys
    assert event["prespecified_numeric_cases"] == index["prespecified_numeric_cases"] == 5832
    assert index["recovery"]["verification"] == release["production_verification"]
    return {"scope": scope, "release": P.pin(lock_release),
            "original_parent": release["native_parent_wait"], "formal_event": event}


def checked_candidate(native, run, manifest):
    readback = run / "READBACK.json"
    checker = run / "native" / f"{native}_isolated_check" / "check.exit.json"
    if not readback.is_file():
        return None
    data = P.read(readback)
    assert P.read(checker)["native_exit"] == 0
    assert P.read(checker)["reason"] is None
    assert data["structure_differences"] == data["numeric_differences"] == 0
    record = data["record"]
    assert (record["native"], record["keys"], record["samples"]) == (native, manifest["component_keys"], 0)
    assert record["ready"]["path"] == str(run / "runs" / str(native) / "READY.json")
    assert data["source_frame"]["path"] == str(run / "runs" / str(native) / str(native) / "source_frame/window.parquet")
    prepare.check_pin(record["ready"])
    prepare.check_pin(data["source_frame"])
    return P.pin(readback)


def run():
    prepare.verify()
    try:
        # Validate the original queue transition before touching the shared lock.
        predecessor = fiscal_predecessor(FISCAL, PERIODS, 773226)
        with launch.compute_lease() as lease:
            held = os.fstat(lease.fileno())
            current = P.LOCK.stat()
            assert (held.st_dev, held.st_ino) == (current.st_dev, current.st_ino)
            assert predecessor == fiscal_predecessor(FISCAL, PERIODS, 773226)
            worker.append("LOCK_ACQUIRED", device=held.st_dev, inode=held.st_ino,
                          pid=os.getpid(), predecessor=predecessor)
            try:
                for native in launch.CANDIDATES:
                    path, manifest = prepare.candidate_manifest(native)
                    previous = checked_candidate(native, path.parent, manifest)
                    if previous is None:
                        worker.one(lease, native)
                        assert checked_candidate(native, path.parent, manifest)
                    else:
                        worker.append("COMPLETED_NATIVE_REUSED", native=native, evidence=previous)
                worker.append("ALL_NATIVE_READBACKS_CONFIRMED", formal_credit_delta=0)
            finally:
                worker.append("LOCK_CLOSING")
    except Waiting as error:
        print(error, file=sys.stderr)
        return 75
    except BlockingIOError:
        print("SHARED_LOCK_BUSY_NO_CANDIDATE_STARTED", file=sys.stderr)
        return 75
    print("ORIGINAL_NATIVE_CHECKS_COMPLETE")
    return 0


def wait_and_run():
    with (WORK / "controller_wait.lock").open("a") as waiter:
        try:
            fcntl.flock(waiter.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("TECHNICAL_WAIT_OWNER_ALREADY_ACTIVE", file=sys.stderr)
            return 75
        print(f"WAITING_FOR_FORMAL_FISCAL_PREDECESSOR pid={os.getpid()}", flush=True)
        deadline = time.monotonic() + 5400
        while time.monotonic() < deadline:
            try:
                fiscal_predecessor(FISCAL, PERIODS, 773226)
            except Waiting:
                time.sleep(15)
                continue
            code = run()
            if code != 75:
                return code
            time.sleep(15)
    print("TECHNICAL_WAIT_LIMIT_REACHED", file=sys.stderr)
    return 75


if __name__ == "__main__":
    action, = sys.argv[1:]
    if not __debug__ or action not in ("run", "wait"):
        raise SystemExit("use run or wait with unoptimized Python")
    raise SystemExit({"run": run, "wait": wait_and_run}[action]())

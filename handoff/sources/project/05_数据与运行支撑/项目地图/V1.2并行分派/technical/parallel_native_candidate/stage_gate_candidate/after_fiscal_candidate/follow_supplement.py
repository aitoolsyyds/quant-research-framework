"""Independently check both actual PRICE265 lanes and prove the shared inode was released."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import follow_fiscal as dispatch


HOME, OWNER = dispatch.HOME, dispatch.OWNER
P, native, stage = dispatch.P, dispatch.native, dispatch.stage
WAIT = HOME / "NATIVE_WAIT.json"
RESULT = HOME / "SUPPLEMENT_RESULT.json"
RELEASE = HOME / "SAME_INODE_RELEASE.json"
NEEDED = (196163, 196419)


def wait_for_native(pid, wait_seconds):
    identity = P.process_identity(pid)
    if identity and not WAIT.is_file():
        command = subprocess.run(["ps", "-p", str(pid), "-o", "command="], capture_output=True,
                                 text=True, timeout=5, check=False)
        entry = HOME / "follow_fiscal.py"
        names = (str(entry), str(entry.relative_to(P.ROOT)))
        dispatch.require(command.returncode == 0 and any(name + " wait-dispatch" in command.stdout for name in names),
                         "EXACT_TECHNICAL_DISPATCH_FOLLOWER_REQUIRED")
    deadline = time.monotonic() + wait_seconds
    while not WAIT.is_file():
        if not identity or P.process_identity(pid) != identity:
            if WAIT.is_file():
                break
            raise native.Pending("TECHNICAL_DISPATCH_FOLLOWER_MISSING_WITHOUT_ACTUAL_PARENT_WAIT")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise native.Pending("WAITING_FOR_ACTUAL_TECHNICAL_PARENT")
        time.sleep(min(5, remaining))
    proof = dispatch.existing()
    dispatch.require(proof is not None and proof["status"] == "ACTUAL_EXISTING_NATIVE_SUCCESS_REUSED",
                     "EXACT_TECHNICAL_DUAL_TERMINAL_REQUIRED")
    return proof


def run_check(security, proof):
    native_ref = proof["native_result"]
    directory = Path(native_ref["path"]).parent / str(security)
    command = [sys.executable, "-B", str(OWNER / "supplement.py"), str(security),
               native_ref["path"], native_ref["sha256"]]
    check_start = native.now().isoformat()
    log_path = HOME / f"supplement_{security}_{time.time_ns()}.log"
    with log_path.open("xb") as log:
        completed = subprocess.run(command, cwd=P.ROOT, stdout=log, stderr=subprocess.STDOUT,
                                   check=False, timeout=600)
    terminal = dict(native=security, exit=completed.returncode, checked_at=native.now().isoformat(),
                    started_at=check_start, command=command, log=P.pin(log_path))
    if completed.returncode != 0:
        return terminal
    lines = log_path.read_bytes().strip().splitlines()
    dispatch.require(bool(lines), "MISSING_TECHNICAL_SUPPLEMENT_TERMINAL")
    report = json.loads(lines[-1])
    original_wait = P.pin(stage.canonical(directory / "WAIT.json"))
    path = OWNER / f"2010_03_{security}/independent_arithmetic/SUMMARY.json"
    summary_ref = P.pin(stage.canonical(path))
    summary = P.read(path)
    dispatch.require(report == {"original_wait": original_wait, "supplemental": summary_ref, "formal_credit": 0},
                     "ORIGINAL_TECHNICAL_SUPPLEMENT_REPORT_DRIFT")
    dispatch.require(summary["native"] == security and summary["status"] == "PASS_INDEPENDENT_SUPPLEMENT"
                     and summary["target_comparisons"] == 5292 and not summary["failures"]
                     and summary["formal_credit_delta"] == 0, "TECHNICAL_SUPPLEMENT_NOT_VERIFIED")
    return terminal | {"original_wait": original_wait, "summary": summary_ref}


def release_after_native(proof, wait_seconds):
    result = P.read(Path(proof["native_result"]["path"]))
    identity = result["same_inode"]
    dispatch.require(identity["path"] == str(P.LOCK), "ORIGINAL_HEAVY_INODE_PATH_REQUIRED")
    binding = {**identity, "native_parent_wait": proof["wait"], "native_result": proof["native_result"],
               "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True}
    parent_at = native.clock(P.read(WAIT)["at"])
    if RELEASE.is_file():
        old = P.read(stage.canonical(RELEASE))
        dispatch.require({key: old[key] for key in binding} == binding
                         and parent_at <= native.clock(old["acquired_at"]) <= native.clock(old["closed_at"]),
                         "EXISTING_TECHNICAL_RELEASE_MISMATCH")
        return P.pin(RELEASE)
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            with P.LOCK.open("rb") as lease:
                stat = os.fstat(lease.fileno())
                dispatch.require((stat.st_dev, stat.st_ino) == (identity["device"], identity["inode"]),
                                 "TECHNICAL_PRODUCTION_INODE_CHANGED")
                fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                opened = native.now()
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise native.Pending("TECHNICAL_SAME_INODE_RELEASE_STILL_BUSY")
            time.sleep(3)
    ended = native.now()
    dispatch.require(parent_at <= opened <= ended, "TECHNICAL_RELEASE_REAL_CLOCK_ORDER")
    return native.publish(RELEASE, binding | {"acquired_at": opened.isoformat(), "closed_at": ended.isoformat()})


def follow(pid, wait_seconds):
    dispatch.require(os.environ.get("CODEX_THREAD_ID") == native.COORDINATOR, "EXACT_COORDINATOR_CHAT_REQUIRED")
    with (HOME / "supplement_follower.lock").open("a") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        print(f"WAITING_FOR_DUAL_PRICE265_TERMINAL pid={os.getpid()} predecessor={pid}", flush=True)
        proof = wait_for_native(pid, wait_seconds)
        if RESULT.is_file():
            record = P.read(stage.canonical(RESULT))
            dispatch.require(record["status"] == "PASS_BOTH_SUPPLEMENTS" and record["native_wait"] == proof["wait"]
                             and record["native_result"] == proof["native_result"]
                             and record["same_inode_release"] == release_after_native(proof, 0),
                             "EXISTING_TECHNICAL_SUPPLEMENT_MISMATCH")
            for check, security in zip(record["checks"], NEEDED, strict=True):
                dispatch.require(check["native"] == security and check["exit"] == 0,
                                 "EXISTING_TECHNICAL_SUPPLEMENT_FAILED")
                for label in ("summary", "original_wait", "log"):
                    ref = check[label]
                    dispatch.require(P.pin(stage.canonical(Path(ref["path"]))) == ref,
                                     "EXISTING_TECHNICAL_SUPPLEMENT_REFERENCE_DRIFT")
            return P.pin(RESULT)
        started = native.now()
        with ThreadPoolExecutor(max_workers=len(NEEDED)) as pool:
            checks = list(pool.map(lambda security: run_check(security, proof), NEEDED))
        dispatch.require(dispatch.existing() == proof, "TECHNICAL_WAIT_CHANGED_AFTER_SUPPLEMENTS")
        if not all(check["exit"] == 0 for check in checks):
            native.publish(HOME / f"SUPPLEMENT_ISSUES_{time.time_ns()}.json",
                           {"status": "SUPPLEMENT_ISSUES", "checks": checks, "native_wait": proof["wait"]})
            raise ValueError("TECHNICAL_SUPPLEMENT_CHILD_FAILED")
        released = release_after_native(proof, 300)
        return native.publish(RESULT, {"status": "PASS_BOTH_SUPPLEMENTS", "native_wait": proof["wait"],
                              "native_result": proof["native_result"], "same_inode_release": released,
                              "checks": checks, "at_started": started.isoformat(),
                              "at_finished": native.now().isoformat(), "formal_credit_delta": 0})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "wait"))
    parser.add_argument("--dispatch-pid", type=int, required=True)
    parser.add_argument("--wait-seconds", type=int, default=10800)
    args = parser.parse_args()
    try:
        dispatch.require(args.dispatch_pid > 1 and 0 <= args.wait_seconds <= 14400, "BOUNDED_TECHNICAL_WAIT_REQUIRED")
        if args.action == "preflight":
            print(json.dumps(wait_for_native(args.dispatch_pid, 0)))
        else:
            print(json.dumps(follow(args.dispatch_pid, args.wait_seconds)))
    except (native.Pending, BlockingIOError) as error:
        print(json.dumps({"status": "WAITING", "reason": str(error) or "TECHNICAL_SUPPLEMENT_FOLLOWER_ACTIVE"}))
        return 75
    except (ValueError, KeyError, OSError, AssertionError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED", "reason": str(error)}))
        return 2
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())

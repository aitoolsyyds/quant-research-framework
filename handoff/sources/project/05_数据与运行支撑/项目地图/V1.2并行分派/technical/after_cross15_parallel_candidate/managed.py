"""Preserve the actual dual-lane parent wait and reuse the original independent supplement."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

import cross_proof as cross
import run as native
from borrow import functions


P, OWNER = native.P, native.WORK
HOME = native.BOARD
WAIT = HOME / "NATIVE_WAIT.json"
RESULT = HOME / "SUPPLEMENT_RESULT.json"
RELEASE = HOME / "SAME_INODE_RELEASE.json"
require = native.require
NEEDED = native.prepare.PAIR


def canonical(path):
    require(path.resolve() == path and path.is_file(), f"NONCANONICAL_TECHNICAL_EVIDENCE:{path.name}")
    return path


def read_pin(ref, path):
    return cross.exact(path, ref)


stage = SimpleNamespace(canonical=canonical, PAIR=NEEDED)
fiscal_proof = SimpleNamespace(checked=read_pin, exit_zero=cross.zero, same_inode=cross.inode)
dispatch = SimpleNamespace(require=require, existing=lambda: existing())

functions("stage_gate_candidate/after_fiscal_candidate/follow_fiscal.py", ["verify_success"], globals())
functions("stage_gate_candidate/after_fiscal_candidate/follow_supplement.py",
          ["run_check", "release_after_native"], globals())


def coordinator():
    require(os.environ.get("CODEX_THREAD_ID") == native.COORDINATOR, "EXACT_COORDINATOR_CHAT_REQUIRED")


def command(slot):
    return [sys.executable, "-B", "-u", str(native.ENTRY), "run",
            "--slot", slot["path"], "--slot-sha256", slot["sha256"]]


def existing():
    if not WAIT.is_file():
        if (HOME / "DISPATCH_INTENT.json").is_file():
            raise native.Pending("ACTUAL_DUAL_PARENT_WAIT_NOT_YET_PRESENT_PRESERVE")
        return None
    wait_ref = P.pin(WAIT)
    wait = cross.exact(WAIT, wait_ref)
    launch = read_pin(wait["launch"], HOME / "LAUNCH.json")
    intent = read_pin(launch["intent"], HOME / "DISPATCH_INTENT.json")
    slot_ref = launch["slot"]
    slot_path = Path(slot_ref["path"])
    require(slot_path.parent == OWNER / "slots", "EXACT_CANDIDATE_SLOT_PATH_REQUIRED")
    slot = read_pin(slot_ref, slot_path)
    require(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
            and wait["pid"] == launch["pid"] and wait["stdout"] == P.pin(canonical(HOME / "native.stdout"))
            and wait["stderr"] == P.pin(canonical(HOME / "native.stderr"))
            and launch["argv"] == intent["argv"] == command(slot_ref)
            and launch["slot"] == intent["slot"] and launch["birth_identity"][0] == wait["pid"]
            and P.process_identity(wait["pid"]) != tuple(launch["birth_identity"])
            and native.clock(launch["at"]) <= native.clock(wait["at"]), "EXACT_PRICE265_PARENT_CUSTODY_DRIFT")
    require(cross.zero(wait["native_exit"]), "REAL_PRICE265_PARENT_FAILED_PRESERVE")
    result = verify_success(HOME, wait, slot_ref, slot["predecessor"]["same_inode"])
    return {"status": "ACTUAL_DUAL_NATIVE_PARENT_SUCCESS", "wait": wait_ref,
            "native_result": result, "slot": slot_ref, "formal_credit": 0}


def dispatch_once(slot, digest):
    coordinator()
    saved = existing()
    if saved is not None:
        require(saved["slot"] == P.pin(slot) and saved["slot"]["sha256"] == digest,
                "PRESERVE_OTHER_SUCCESSFUL_PRICE265_SLOT")
        return saved
    exact_native = native.authorize(slot, digest)
    require(not HOME.exists() and not HOME.is_symlink(), "PARTIAL_TECHNICAL_DISPATCH_BOARD_PRESERVE")
    HOME.mkdir()
    slot_ref = P.pin(slot)
    require(exact_native == native.read_slot(slot, digest), "SLOT_DRIFT_BEFORE_EXACT_DISPATCH")
    argv = command(slot_ref)
    intent = native.publish(HOME / "DISPATCH_INTENT.json", {"argv": argv, "slot": slot_ref, "at": native.now().isoformat()})
    output, errors = HOME / "native.stdout", HOME / "native.stderr"
    with output.open("xb") as out, errors.open("xb") as err, subprocess.Popen(
        argv, cwd=P.ROOT, stdout=out, stderr=err, start_new_session=True,
    ) as child:
        launch = None
        try:
            identity = P.process_identity(child.pid)
            require(identity is not None, "ACTUAL_DUAL_CHILD_IDENTITY_UNOBSERVED")
            launch = native.publish(HOME / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH",
                "intent": intent, "slot": slot_ref, "pid": child.pid, "parent": os.getpid(),
                "birth_identity": identity, "argv": argv, "at": native.now().isoformat()})
        finally:
            code = child.wait()
            native.publish(WAIT, {"source": "ACTUAL_PARENT_WAIT", "launch": launch, "pid": child.pid,
                                  "native_exit": code, "at": native.now().isoformat(),
                                  "stdout": P.pin(output), "stderr": P.pin(errors)})
    return existing()


def checked_supplements(record, proof):
    require(record["status"] == "PASS_BOTH_SUPPLEMENTS" and record["native_wait"] == proof["wait"]
            and record["native_result"] == proof["native_result"] and record["formal_credit_delta"] == 0
            and [check["native"] for check in record["checks"]] == list(NEEDED)
            and RELEASE.is_file() and record["same_inode_release"] == release_after_native(proof, 0),
            "EXISTING_DUAL_SUPPLEMENT_CUSTODY_DRIFT")
    for check in record["checks"]:
        for name in ("original_wait", "summary", "log"):
            reference = check[name]
            require(reference == P.pin(canonical(Path(reference["path"]))), "SAVED_DUAL_SUPPLEMENT_REFERENCE_DRIFT")
        summary = P.read(Path(check["summary"]["path"]))
        require(cross.zero(check["exit"]) and summary["native"] == check["native"]
                and summary["status"] == "PASS_INDEPENDENT_SUPPLEMENT" and summary["target_comparisons"] == 5292
                and not summary["failures"], "SAVED_DUAL_SUPPLEMENT_RESULT_DRIFT")


def supplement():
    coordinator()
    proof = existing()
    if proof is None:
        raise native.Pending("WAITING_FOR_ACTUAL_PRICE265_DISPATCH")
    with (HOME / "supplement_follower.lock").open("a") as private:
        fcntl.flock(private.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        if RESULT.is_file():
            checked_supplements(P.read(RESULT), proof)
            return P.pin(RESULT)
        require(not any(HOME.glob("SUPPLEMENT_ISSUES*")) and not any(HOME.glob("supplement_*.log")),
                "ORIGINAL_SUPPLEMENT_ATTEMPT_PRESERVED")
        started = native.now().isoformat()
        with ThreadPoolExecutor(max_workers=2) as pool:
            checks = list(pool.map(lambda security: run_check(security, proof), NEEDED))
        require(existing() == proof, "PRICE265_TRUE_PARENT_PROOF_CHANGED")
        if not all(cross.zero(check["exit"]) for check in checks):
            native.publish(HOME / f"SUPPLEMENT_ISSUES_{time.time_ns()}.json",
                           {"status": "SUPPLEMENT_CHILD_FAILED_PRESERVE", "checks": checks, "native_wait": proof["wait"]})
            raise ValueError("SUPPLEMENT_CHILD_FAILED_PRESERVE")
        released = release_after_native(proof, 300)
        record = {"status": "PASS_BOTH_SUPPLEMENTS", "native_wait": proof["wait"], "native_result": proof["native_result"],
                  "same_inode_release": released, "checks": checks, "at_started": started,
                  "at_finished": native.now().isoformat(), "formal_credit_delta": 0}
        checked_supplements(record, proof)
        return native.publish(RESULT, record)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("dispatch", "readback", "supplement"))
    parser.add_argument("--slot", type=Path)
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    require(__debug__, "UNOPTIMIZED_PYTHON_REQUIRED")
    if args.action == "dispatch":
        return dispatch_once(args.slot, args.slot_sha256)
    require(args.slot is args.slot_sha256 is None, "UNEXPECTED_SLOT_ON_READBACK")
    if args.action == "supplement":
        return supplement()
    return existing() or {"status": "WAITING_FOR_ACTUAL_PRICE265_DISPATCH"}


if __name__ == "__main__":
    try:
        print(json.dumps(main(), ensure_ascii=False))
    except (native.Pending, BlockingIOError) as error:
        print(json.dumps({"status": "WAITING", "reason": str(error)}))
        raise SystemExit(75)
    except (AssertionError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_PRESERVE", "reason": str(error)}))
        raise SystemExit(2)

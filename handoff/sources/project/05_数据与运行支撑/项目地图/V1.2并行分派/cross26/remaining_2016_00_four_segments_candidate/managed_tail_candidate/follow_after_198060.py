"""Coordinator-only bounded follower for the existing Cross26 tail controller."""
import argparse
from datetime import timedelta
import fcntl
import json
from pathlib import Path
import subprocess
import sys
import time

import managed_tail as M

A, C = M.A, M.C
HERE = Path(__file__).resolve().parent
ATTEMPT = HERE / "attempt-001"
SLOT = HERE / "SLOT-attempt-001.json"
BOARD = HERE / "moderator_follow"
RELEASE = HERE / "CANDIDATE_RELEASE.json"
RELEASE_SHA = "662684d51e227a0a136c3d1b51ff178dc702de0063ec83008ffa7587ddc37fee"


def managed(action, *extra):
    argv = [str(C.NATIVE), "-B", str(M.ENTRY), action, ATTEMPT.name, *extra]
    proc = subprocess.run(argv, cwd=C.PROJECT, capture_output=True, text=True, check=False)
    try:
        body = json.loads(proc.stdout)
    except json.JSONDecodeError:
        body = None
    return {"argv": argv, "actual_exit": proc.returncode, "result": body, "stderr": proc.stderr,
            "stdout": proc.stdout, "at": A.L.now()}


def preview():
    release = C.read(C.pin(RELEASE, RELEASE_SHA), RELEASE)
    C.need(C.pin(M.ENTRY) in release["pins"], "SEALED_ORIGINAL_TAIL_ENTRY_DRIFT")
    got = managed("preflight")
    status = got["result"]
    C.need(isinstance(status, dict) and (
        (got["actual_exit"] == 75 and status["status"] == "PENDING") or
        (got["actual_exit"] == 0 and status["status"] == "READ_ONLY_STAGE_TEMPLATE")),
        "ORIGINAL_TAIL_PREFLIGHT_FAILED_PRESERVE:" + got["stderr"])
    return got


def own_terminal(board, claim):
    digest = claim["slot"]["sha256"]
    C.need(C.pin(SLOT, digest) == claim["slot"], "EXISTING_TAIL_SLOT_DRIFT_PRESERVED")
    wait_path = ATTEMPT / "WAIT.json"
    if not wait_path.is_file():
        return {"status": "EXISTING_SLOT_WITHOUT_ACTUAL_WAIT_PRESERVED", "slot": claim["slot"]}, 75
    wait_ref, wait, launch = M.checked_parent(ATTEMPT)
    C.need(launch["slot"] == claim["slot"], "EXISTING_TAIL_PARENT_SLOT_BINDING_CHANGED")
    if wait["native_exit"] != 0:
        return {"status": "EXISTING_TAIL_NATIVE_FAILURE_PRESERVED", "actual_wait": wait_ref,
                "native_exit": wait["native_exit"]}, wait["native_exit"]
    old = board / "FINAL_READBACK.json"
    if old.is_file():
        result = C.read(C.pin(old), old)
        release = C.read(result["same_inode_release"], ATTEMPT / "SAME_INODE_RELEASE.json")
        C.need(result["parent_wait"] == release["parent_wait"] == wait_ref
               and result["tail_completions"] == release["tail_completions"] == C.pin(ATTEMPT / "TAIL_COMPLETIONS.json")
               and release["acquired"] is release["closed"] is True, "EXISTING_TAIL_FINAL_RECEIPT_DRIFT")
        return result, 0
    closed = managed("read-and-close", digest)
    C.need(closed["actual_exit"] == 0, "ORIGINAL_TAIL_READ_AND_CLOSE_FAILED_PRESERVE:" + closed["stderr"])
    result = closed["result"]
    C.need(result["parent_wait"] == wait_ref and result["closed"] is True, "ORIGINAL_TAIL_FINAL_RECEIPT_MISMATCH")
    A.save(old, result)
    return result, 0


def follow(wait_seconds, slot_minutes):
    A.coordinator()
    C.need(wait_seconds >= 0 and slot_minutes > 0, "NONNEGATIVE_WAIT_AND_POSITIVE_SLOT_REQUIRED")
    BOARD.mkdir(exist_ok=True)
    with (BOARD / "watch.lock").open("a+b") as watcher:
        fcntl.flock(watcher.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        claim_path = BOARD / "CLAIM.json"
        if claim_path.is_file():
            claim = C.read(C.pin(claim_path), claim_path)
            return own_terminal(BOARD, claim)
        if SLOT.exists() or SLOT.is_symlink() or ATTEMPT.exists():
            return {"status": "PREEXISTING_SLOT_OR_ATTEMPT_PRESERVED"}, 75
        stop = time.monotonic() + wait_seconds
        while True:
            gate = preview()
            status = gate["result"]
            if gate["actual_exit"] == 0:
                break
            pending = BOARD / "WAITING.json"
            if not pending.exists():
                A.save(pending, gate)
            remaining = stop - time.monotonic()
            if remaining <= 0:
                return status, 75
            time.sleep(min(5, remaining))
        C.need(not SLOT.exists() and not ATTEMPT.exists(), "PREEXISTING_SLOT_OR_ATTEMPT_PRESERVED")
        preflight = A.save(BOARD / "READY_PREFLIGHT.json", gate)
        fields = status["slot_fields"]
        now = C.clock(A.L.now())
        C.need(fields["predecessor"]["readback"] == C.pin(M.TECH_READBACK)
               and C.clock(fields["predecessor"]["closed_by"]) <= now, "REQUIRE_ACTUAL_198060_READBACK_BEFORE_ISSUE")
        slot = A.save(SLOT, fields | {"start_at": now.isoformat(),
                                     "end_at": (now + timedelta(minutes=slot_minutes)).isoformat()})
        claim = {"preflight": preflight, "slot": slot, "issued_at": now.isoformat()}
        A.save(claim_path, claim)
        result = managed("dispatch", slot["sha256"])
        A.save(BOARD / "DISPATCH_WAIT.json", result)
        if result["actual_exit"] != 0 and not (ATTEMPT / "WAIT.json").is_file():
            return {"status": "ORIGINAL_DISPATCH_FAILURE_PRESERVED", "slot": slot,
                    "actual_exit": result["actual_exit"], "stderr": result["stderr"]}, result["actual_exit"]
        return own_terminal(BOARD, claim)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("preview")
    run = modes.add_parser("follow")
    run.add_argument("--wait-seconds", required=True, type=int)
    run.add_argument("--slot-minutes", required=True, type=int)
    args = parser.parse_args()
    if args.mode == "preview":
        reply = preview()
        output, code = reply["result"], reply["actual_exit"]
    else:
        output, code = follow(args.wait_seconds, args.slot_minutes)
    print(json.dumps(output, ensure_ascii=False, indent=2))
    raise SystemExit(code)

"""Dispatch the original 198060 continuation after PRICE77 releases the shared stage."""

import argparse
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import subprocess
import time

import managed as native


HERE = native.HERE
BOARD = HERE / "moderator_follow"
PRICE = HERE.parents[1] / "recursive77_existing_endpoint_audit/formal_after_fresh"
PRICE_RELEASE = HERE.parents[1] / "recursive77_fresh_eleven_candidate/fresh-001/controller_launch/SAME_INODE_RELEASE.json"
PRICE_RETRY = HERE.parents[1] / "recursive77_fresh_retry_candidate/fresh-002/controller_launch/SAME_INODE_RELEASE.json"
CONTROL = native.PROJECT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
EVENTS = "验收记录.jsonl"
TASKS = ["price77.20201231.verified-existing-six", "price77.20201231.resumed-05-06-and-first-28-31"]
PHASES = ["A-001", "A-002", "A-003", "B-001"]
ENTRY_SHA = "881a7fb760437ff7cb080b95ee51439927f0992eeb73fb0f4e9d820e8ed03b75"


class Pending(RuntimeError):
    pass


def read_pin(reference):
    path = Path(reference["path"])
    native.need(path.resolve() == path and path.is_file(), "NONCANONICAL_ACTUAL_RECEIPT:" + path.name)
    actual, body = native.load(path)
    native.need(actual == reference, "ACTUAL_INPUT_RECEIPT_CHANGED:" + path.name)
    return body


def previous(final_path=PRICE / "FINAL_READBACK.json", control=CONTROL, release_path=PRICE_RELEASE):
    if not final_path.is_file():
        raise Pending("WAIT_FOR_ACTUAL_PRICE77_FORMAL_READBACK")
    final, proof = native.load(final_path)
    intent, plan = native.load(final_path.with_name("INTENT.json"))
    native.need(proof["status"] == "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
                and proof["transactions"] == TASKS and proof["accepted_keys"] == 243960
                and proof["accepted_buckets"] == 55 and proof["formal_written"] is True
                and proof["books"] == plan["after"], "WRONG_ACTUAL_PRICE77_FORMAL_READBACK")
    released = plan["proof"]["fresh_release"]
    if release_path == PRICE_RELEASE and Path(released["path"]) == PRICE_RETRY:
        failed = plan["proof"]["failed_fresh"]
        previous_wait = read_pin(failed)
        native.need(plan["proof"]["recovery"] == "PRICE77_FRESH002_ORIGINAL_RETAINED_WINDOW"
                    and Path(failed["path"]) == PRICE_RELEASE.with_name("WAIT.json")
                    and previous_wait["source"] == "ACTUAL_PARENT_WAIT" and type(previous_wait["native_exit"]) is int
                    and previous_wait["native_exit"] == 2, "PRICE77_RETRY_PREVIOUS_FAILURE_NOT_BOUND")
        success = plan["proof"]["retry_parent_wait"]
        actual_retry = read_pin(success)
        native.need(Path(success["path"]) == PRICE_RETRY.with_name("WAIT.json")
                    and actual_retry["source"] == "ACTUAL_PARENT_WAIT"
                    and type(actual_retry["native_exit"]) is int and actual_retry["native_exit"] == 0,
                    "PRICE77_RETRY_ACTUAL_SUCCESSFUL_PARENT_REQUIRED")
        release_path = PRICE_RETRY
    native.need(Path(released["path"]) == release_path, "WRONG_ACTUAL_PRICE77_RELEASE_PATH")
    release = read_pin(released)
    lock = {name: release[name] for name in ("path", "device", "inode")}
    native.need(release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and
                release["acquired"] is release["closed"] is True and lock == plan["proof"]["lock"] and
                [item["bucket"] for item in release["accepted"]] == [28, 31] and
                native.clock(release["closed_at"]) <= native.clock(proof["at"]),
                "PRICE77_SAME_PRODUCTION_LEASE_NOT_CLOSED")
    native.need(set(proof["books"]) == {EVENTS, "阶段进度百分比_当前.json", "自动财报162阶段验收索引_v1.json"}
                and all(native.pin(control / name)["sha256"] == digest for name, digest in proof["books"].items()),
                "PRICE77_FORMAL_BOOKS_MOVED_REQUIRE_CONTROLLER_REVIEW")
    history = [json.loads(line) for line in (control / EVENTS).read_text().splitlines()]
    owned = [event for event in history if event.get("task_id") in TASKS]
    native.need([item["task_id"] for item in owned] == TASKS and
                [item["accepted_keys"] for item in owned] == [228338, 243960] and
                all(item["fixed_endpoint_only"] is True and not item["effects"] for item in owned),
                "PRICE77_EXACT_TWO_FORMAL_EVENTS_REQUIRED")
    return {"final": final, "intent": intent, "physical_release": released, "lock": lock}


def controlled_entry():
    native.need(os.environ.get("CODEX_THREAD_ID") == native.ISSUER
                and native.pin(HERE / "managed.py")["sha256"] == ENTRY_SHA,
                "ORIGINAL_198060_COORDINATOR_AND_PINNED_ENTRY_REQUIRED")


def bound_slot(predecessor):
    binding, plan = native.contract()
    native.need(binding["shared_lock"] == predecessor["lock"], "ORIGINAL_198060_LEASE_INODE_CHANGED")
    native.verify_ancestors(plan, start=37)
    checked = subprocess.run(["lsof", "-nP", "-Fp", str(native.LOCK)], capture_output=True, text=True,
                             timeout=5, check=False)
    if checked.returncode == 0 and any(line.startswith("p") for line in checked.stdout.splitlines()):
        raise Pending("WAIT_FOR_RELEASED_PRODUCTION_LOCK_TO_BE_IDLE")
    native.need(checked.returncode == 1 and not checked.stdout and not checked.stderr
                and native.shared_identity() == predecessor["lock"], "INVALID_LIVE_LOCK_OWNER_OBSERVATION")
    opened = native.now()
    return binding | {"start_at": opened.isoformat(),
                      "end_at": (opened + timedelta(minutes=native.MAX_MINUTES)).isoformat()}


def terminal(wait_ref, launch_ref):
    wait = read_pin(wait_ref)
    launch = read_pin(launch_ref)
    native.need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["launch"] == launch_ref
                and wait["pid"] == launch["pid"] and type(wait["native_exit"]) is int
                and wait["native_exit"] == 0, "198060_NATIVE_FAILURE_OR_RECEIPT_CHANGE_PRESERVED")
    actual, receipt = native.load(native.ATTEMPT / "RESULT.json")
    native.need(receipt["status"] == "RECOVERED_198060_RETAINED_37_AND_ORIGINAL_B_PASSED"
                and receipt["scope"] == native.SCOPE and receipt["old_blocks"] == 37
                and receipt["new_blocks"] == 26 and receipt["total_keys"] == 79632
                and receipt["frozen_b_samples"] == 0 and receipt["formal_credit"] == 0
                and receipt["descriptor_closed"] is True and receipt["shared_lock"] == launch["binding"]["lock"],
                "198060_WRONG_REAL_RESULT_SCOPE")
    dispatch = read_pin(receipt["dispatch"])
    ready = read_pin(receipt["ready"])
    native.need(dispatch["pid"] == wait["pid"] and dispatch["slot"] == launch["slot"]
                and [row["phase"] for row in receipt["native_phases"]] == PHASES
                and ready is not None, "198060_WRONG_PRODUCTION_PARENT_OR_PHASES")
    for row in receipt["native_phases"]:
        own_launch, own_wait, report = (read_pin(row[name]) for name in ("launch", "wait", "report"))
        native.need(own_wait["source"] == "OWN_SUBPROCESS_WAIT" and type(own_wait["native_exit"]) is int
                    and own_wait["native_exit"] == 0 and own_wait["pid"] == own_launch["pid"] == report["pid"]
                    and report["parent"] == wait["pid"] and row["phase"] == report["phase"], "198060_PHASE_WAIT_CHANGED")
    return {"status": "198060_ACTUAL_COLD_CONTINUATION_INDEPENDENT_READBACK", "frozen_keys": 79632,
            "previous_keys_retained": 46768, "new_keys": 32864, "fixed_numeric_samples": 0, "formal_credit": 0,
            "parent_wait": wait_ref, "receipt": actual, "predecessor": launch["binding"], "at": native.now().isoformat()}


def dispatch(binding):
    native.need(not native.ATTEMPT.exists() and not native.SLOT.exists(), "PRESERVE_EXISTING_198060_SLOT_OR_ATTEMPT")
    slot_body = bound_slot(binding)
    native.need(previous() == binding, "PRICE77_PREDECESSOR_CHANGED_BEFORE_SIGNING")
    slot = native.write(native.SLOT, slot_body)
    command = [str(native.PYTHON), "-I", "-B", "-u", str(HERE / "managed.py"), "dispatch", "--slot-sha256", slot["sha256"]]
    stdout, stderr = BOARD / "native.stdout", BOARD / "native.stderr"
    with stdout.open("xb") as out, stderr.open("xb") as err, subprocess.Popen(
        command, cwd=native.PROJECT, stdin=subprocess.DEVNULL, stdout=out, stderr=err, start_new_session=True,
    ) as process:
        launch = native.write(BOARD / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": process.pid,
                              "command": command, "binding": binding, "slot": slot, "at": native.now().isoformat()})
        native_exit = process.wait()
        wait = native.write(BOARD / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": process.pid, "launch": launch,
                            "native_exit": native_exit, "stdout": native.pin(stdout), "stderr": native.pin(stderr),
                            "at": native.now().isoformat()})
    return terminal(wait, launch)


def follow(wait_seconds):
    controlled_entry()
    BOARD.mkdir(exist_ok=True)
    with (BOARD / "watch.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = BOARD / "READBACK.json"
        if (BOARD / "WAIT.json").is_file():
            verified = terminal(native.pin(BOARD / "WAIT.json"), native.pin(BOARD / "LAUNCH.json"))
            if result.is_file():
                ref, saved = native.load(result)
                native.need(all(saved[k] == v for k, v in verified.items() if k != "at"), "198060_READBACK_CHANGED")
                return ref
            return native.write(result, verified)
        native.need(not (BOARD / "LAUNCH.json").exists(), "PRESERVE_198060_WITHOUT_ORIGINAL_PARENT_WAIT")
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                return native.write(result, dispatch(previous()))
            except Pending as issue:
                if not (BOARD / "WAITING.json").exists():
                    native.write(BOARD / "WAITING.json", {"pid": os.getpid(), "reason": str(issue),
                                                         "at": native.now().isoformat()})
                if (remaining := deadline - time.monotonic()) <= 0:
                    raise
                time.sleep(min(5, remaining))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    try:
        print(json.dumps(follow(args.wait_seconds), ensure_ascii=False))
    except Pending as issue:
        print(json.dumps({"status": "PENDING", "reason": str(issue)}))
        raise SystemExit(75)

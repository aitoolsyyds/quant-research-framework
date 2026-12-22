"""Independently review the actual two-bucket recovery and post the preserved PRICE77 batch."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("recursive77_existing_endpoint_audit")
ORIGINAL = HERE.with_name("recursive77_fresh_eleven_candidate")
OWNED = HERE / "fresh-002"
BOARD = OWNED / "controller_launch"
OWNER = "REF_REDACTED"
B = HERE / "independent_b/verify.py"
A = HERE / "retry.py"

sys.path.insert(0, str(PRIOR))
import formal_after_fresh as formal
import rehearse_adoption as six
import resume_pair
sys.path.insert(0, str(ORIGINAL))
import custody
import managed as original
sys.path.pop(0)
sys.path.pop(0)


def exact(path, ref=None):
    value = six.pin(path)
    six.require(ref is None or ref == value, f"PRICE77_RETRY_PIN_CHANGED:{path.name}")
    return value, formal.pinned_doc(value)


def failed_original():
    _, sref = original.read_stage(original.pin(original.STAGE)["sha256"])
    _, oref = original.read_order(original.pin(original.ORDER)["sha256"])
    wait_pin, wait = original.checked_actual_parent(sref, oref)
    six.require(wait["native_exit"] == 2, "PRICE77_RETRY_REQUIRES_THE_PRESERVED_ORIGINAL_FAILURE")
    for bucket in custody.FRESH:
        base = original.BOARD / f"bucket_{bucket:02d}"
        _, child = exact(base / "WAIT.json")
        _, launched = exact(base / "LAUNCH.json", child["launch"])
        six.require(child["source"] == "OWN_SUBPROCESS_WAIT" and type(child["native_exit"]) is int
                    and child["native_exit"] == 2 and child["pid"] == launched["pid"]
                    and launched["parent_pid"] == wait["pid"] and child["stdout"] == six.pin(base / "native.log")
                    and "PRICE77_FIRST_PASS_UNAPPROVED_ORIGINAL_DATA_BODY" in (base / "native.log").read_text(),
                    "PRICE77_RETRY_FIRST_FAILURE_CAUSE_CHANGED")
    return wait_pin


def compute():
    parent = BOARD / "WAIT.json"
    if not parent.is_file() or parent.stat().st_size == 0:
        raise formal.Pending("WAIT_PRICE77_FRESH002_ACTUAL_A_PARENT")
    pref, wait = exact(parent)
    resume_pair.actual_wait(wait)
    _, launch = exact(BOARD / "LAUNCH.json", wait["launch"])
    _, lease = exact(BOARD / "LEASE.json")
    stage_pin, stage = exact(HERE / "STAGING.json", launch["stage"])
    order_pin, order = exact(HERE / "CONTROLLER_ORDER.json", launch["order"])
    wref, _ = exact(BOARD / "WINDOW_HANDOFF.json", wait["window_handoff"])
    six.require(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"] == lease["pid"]
                and launch["identity"][0] == wait["pid"] and original.process_identity(wait["pid"]) != tuple(launch["identity"])
                and launch["argv"] == [sys.executable, "-B", str(A), "run", stage_pin["sha256"], order_pin["sha256"]]
                and wait["stdout"] == six.pin(BOARD / "native.stdout") and wait["stderr"] == six.pin(BOARD / "native.stderr")
                and stage["scope"] == wait["scope"] == launch["scope"] == order["schema"]
                and stage["entry"] == six.pin(A) and order["issuer_chat"] == OWNER
                and lease["stage"] == stage_pin and lease["order"] == order_pin and lease["window_handoff"] == wref
                and custody.stat_shape(custody.LOCK) == lease["same_inode"] == order["same_inode"],
                "PRICE77_RETRY_ACTUAL_PARENT_OR_INODE_CHANGED")
    children = []
    for bucket in custody.FRESH:
        path = BOARD / f"bucket_{bucket:02d}"
        cref, child = exact(path / "WAIT.json")
        _, issued = exact(path / "LAUNCH.json", child["launch"])
        _, body = exact(path / "BODY_OPEN_AUDIT.json")
        six.require(child["source"] == "OWN_SUBPROCESS_WAIT" and type(child["native_exit"]) is int
                    and child["native_exit"] == 0 and child["pid"] == issued["pid"]
                    and issued["parent_pid"] == wait["pid"] and body["D74_body_opens"] == body["raw_vendor_body_opens"] == 0
                    and body["cached_window_opened"], "PRICE77_RETRY_NEW_ACTUAL_BODY_OR_WAIT_REQUIRED")
        children.append({"bucket": bucket, "wait": cref, "directory": path})
    return pref, wait, wref, lease["same_inode"], children


def review(parent, handoff, child):
    bucket, path = child["bucket"], child["directory"]
    result = path / "INDEPENDENT_REVIEW.json"
    argv = [sys.executable, "-B", str(B), "bucket", str(bucket), "--wait", parent["path"], "--window-handoff", handoff["path"]]
    if not result.is_file():
        with (path / "independent.stdout").open("xb") as out, (path / "independent.stderr").open("xb") as err:
            proc = subprocess.run(argv, cwd=original.ROOT, stdout=out, stderr=err, check=False, timeout=240)
        response = {"source": "ACTUAL_INDEPENDENT_CHILD_WAIT", "at": original.stamp(), "actual_exit": proc.returncode,
                    "actual_argv": argv, "native_wait": child["wait"], "stdout": six.pin(path / "independent.stdout"),
                    "stderr": six.pin(path / "independent.stderr")}
        if proc.returncode == 0:
            response["result"] = six.read(path / "independent.stdout")
        formal.publish(result, response)
    ref, checked = exact(result)
    six.require(checked["source"] == "ACTUAL_INDEPENDENT_CHILD_WAIT" and type(checked["actual_exit"]) is int
                and checked["actual_exit"] == 0 and checked["actual_argv"] == argv and checked["native_wait"] == child["wait"]
                and checked["result"] == formal.pinned_doc(checked["stdout"])
                and checked["stderr"] == six.pin(path / "independent.stderr"), f"PRICE77_RETRY_INDEPENDENT_FAILURE:{bucket}")
    return formal.review_scope(child, ref)


def close_lock(lock, wait, rows):
    path = BOARD / "SAME_INODE_RELEASE.json"
    accepted = [{"bucket": row["bucket"], "wait": row["native_wait"], "independent": row["independent"], "keys": row["keys"]}
                for row in rows]
    fields = lock | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
                     "native_parent_wait": wait, "accepted": accepted}
    if not path.is_file():
        with formal.existing_lock(custody.LOCK, lock):
            opened = original.stamp()
        formal.publish(path, fields | {"acquired_at": opened, "closed_at": original.stamp()})
    ref, actual = exact(path)
    six.require(all(actual[k] == v for k, v in fields.items()), "PRICE77_RETRY_RELEASE_DRIFT")
    return ref


def proof():
    failed = failed_original()
    parent_ref, parent, handoff, lock, children = compute()
    prior_stage = six.read(original.STAGE)["input"]["predecessor_old_pair"]
    old = prior_stage["wave33"]
    if not (formal.BOARD / "INTENT.json").is_file():
        six.require(resume_pair.predecessor() == old, "PRICE77_RETRY_REQUIRE_EXACT_WAVE33_BOOKS")
    _, specs = custody.old_rows()
    six.require(custody.verified_pair(custody.BOARD, old, specs, lock, original.SOURCE, sys.executable) == prior_stage,
                "PRICE77_RETRY_OLD_05_06_PROOF_CHANGED")
    custody.ordered(original.doc(Path(failed["path"]))["at"], parent["at"])
    cached = [review(parent_ref, handoff, child) for child in children]
    released = close_lock(lock, parent_ref, cached)
    prior = [formal.review_scope(row, row["review"]) for row in prior_stage["actual_reviews"]]
    return {"wave33": old["final"], "old_release": prior_stage["same_inode_release"], "fresh_release": released,
            "lock": lock, "reviews": prior + cached, "existing_six": six.actual_review(),
            "failed_fresh": failed, "recovery": "PRICE77_FRESH002_ORIGINAL_RETAINED_WINDOW",
            "retry_parent_wait": parent_ref, "window_handoff": handoff}


def run(seconds):
    six.require(os.environ.get("CODEX_THREAD_ID") == OWNER, "PRICE77_ORIGINAL_COORDINATOR_ONLY")
    formal.BOARD.mkdir(exist_ok=True)
    deadline = time.monotonic() + seconds
    with (formal.BOARD / "watch.lock").open("a+b") as watch:
        fcntl.flock(watch, fcntl.LOCK_EX | fcntl.LOCK_NB)
        while True:
            try:
                witnessed = proof()
                with formal.existing_lock(custody.LOCK, witnessed["lock"]), formal.existing_lock(formal.WORK / "export.lock"):
                    outcome = formal.post(six.CONTROL, formal.WORK, formal.BOARD, witnessed)
                    path = formal.BOARD / "FINAL_READBACK.json"
                    if not path.is_file():
                        formal.publish(path, outcome | {"at": original.stamp()})
                    six.require(all(six.read(path)[k] == v for k, v in outcome.items()), "PRICE77_RECOVERY_POST_READBACK_DRIFT")
                    return six.pin(path)
            except formal.Pending as issue:
                waiting = formal.BOARD / f"RETRY_WAITING_{os.getpid()}.json"
                if not waiting.is_file():
                    formal.publish(waiting, {"reason": str(issue), "pid": os.getpid(), "at": original.stamp()})
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(5, remaining))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--wait-seconds", type=int, default=0)
    args = cli.parse_args()
    six.ledger = six.load_original()
    try:
        print(json.dumps(run(args.wait_seconds), ensure_ascii=False))
    except formal.Pending as issue:
        print(json.dumps({"status": "PENDING", "reason": str(issue)}, ensure_ascii=False))
        raise SystemExit(75)

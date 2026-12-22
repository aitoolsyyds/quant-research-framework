"""Rehearse posting the six independently checked PRICE77 endpoint buckets."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType

from verify_resumed_bucket import CONTROL, FACTOR, HERE, digest, read, require


AXIS = "PRICE77_fixed_seed_single_endpoint_current"
EVENT = "PRICE77_FIXED_ENDPOINT_LIMITED_BATCH_ACCEPTED_V1"
BUCKETS = (19, 23, 29, 30, 36, 51)
LEDGER = FACTOR / "本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/ledger.py"
LEDGER_SHA = "1b8b5f25638270ed2cd94178819e075574339c382cd6d8577f62eb38533b5926"
PRIVATE_SUFFIX = "price77-adoption-private-"


def pin(path):
    return {"path": str(path), **digest(path)}


def actual_review():
    result = read(HERE / "RESULT.json")
    require(result["status"] == "PASS_EXISTING_FIXED_ENDPOINT_BUCKETS" and result["vendor_raw_reads"] == 0 and
            not result["full_history"] and tuple(sorted(r["bucket"] for r in result["actual_exits"])) == BUCKETS,
            "EXACT_EXISTING_SIX_NATIVE_REVIEWS_REQUIRED")
    receipts = []
    for row in sorted(result["actual_exits"], key=lambda item: item["bucket"]):
        bucket = row["bucket"]
        path = CONTROL / f"C100递归77桶{bucket:02d}中控独立验收_v1.json"
        wait = HERE / f"BUCKET_{bucket:02d}_WAIT.json"
        require(type(row["exit"]) is int and row["exit"] == 0 and type(row["pid"]) is int and row["pid"] > 1 and
                read(wait) == row and row["receipt"] == pin(path) and read(path) == row["result"] and
                row["log"] == pin(HERE / f"bucket_{bucket:02d}.log"), "ACTUAL_C100_WAIT_OR_INDEPENDENT_RECEIPT_CHANGED")
        data = row["result"]
        require(data["bucket"] == bucket and data["keys"] == 107 * data["natives"] and
                data["independent_numeric_cases"] + data["independent_nonfinite_cases"] == 2 * data["natives"] and
                data["effects"] is data["fullhistory"] is data["all77_independent_arithmetic"] is False,
                "EXACT_FIXED_ENDPOINT_ARITHMETIC_SCOPE_REQUIRED")
        receipts.append({"bucket": bucket, "keys": data["keys"], "receipt": row["receipt"], "wait": pin(wait)})
    require(sum(row["keys"] for row in receipts) == 24931, "C100_FIXED_ENDPOINT_KEY_DELTA_CHANGED")
    return receipts


def change(ctl, snapshot, facts):
    review = read(HERE / "PROPOSED_PRICE77_AXIS.json")
    progress = json.loads(snapshot["raw"][ledger.PROGRESS])
    axis, target = progress[AXIS], review["after"]
    log = snapshot["raw"][ledger.EVENTS]
    require(log.endswith(b"\n"), "INVALID_EXISTING_EVENT_LOG")
    task = "price77.20201231.verified-existing-six"
    events = [row for line in log.splitlines() if (row := json.loads(line)).get("task_id") == task]
    require(review["status"] == "PRIVATE_AXIS_PREVIEW_WAIT_SHARED_PRODUCER_CHAIN" and not review["production_write"] and
            tuple(review["new_buckets"]) == BUCKETS and (target["accepted_keys"], target["accepted_natives"]) == (228338, 2134),
            "APPROVED_PREVIEW_SCOPE_DRIFT")
    expected = dict(task_id=task, event=EVENT, period="20201231", buckets=list(BUCKETS), evidence=facts,
                    added_keys=24931, accepted_keys=228338, fixed_endpoint_only=True,
                    all77_independent_arithmetic=False, effects=False)
    if events:
        require(len(events) == 1 and all(events[0][k] == v for k, v in expected.items()) and axis == target,
                "WRITTEN_PRICE77_EVENT_AND_PROGRESS_DIVERGED")
        return [], {}
    require(len(axis["accepted_buckets"]) == len(set(axis["accepted_buckets"])) == 45 and
            axis["accepted_buckets"] + list(BUCKETS) == target["accepted_buckets"] and
            not set(axis["accepted_buckets"]).intersection(BUCKETS) and
            axis["accepted_keys"] == 203407 and axis["planned_keys"] == target["planned_keys"] == 277130,
            "ORIGINAL_PRICE77_PROGRESS_MOVED_REVIEW_BEFORE_ADOPTION")
    when = ledger.now()
    progress[AXIS] = target
    progress["at"] = when
    event = (json.dumps(expected | {"at": when}, ensure_ascii=False, sort_keys=True) + "\n").encode()
    return [task], {ledger.INDEX: snapshot["raw"][ledger.INDEX], ledger.EVENTS: log + event, ledger.PROGRESS: ledger.wire(progress)}


def load_original():
    require(digest(LEDGER)["sha256"] == LEDGER_SHA, "ORIGINAL_SHARED_LEDGER_IMPLEMENTATION_CHANGED")
    sys.path.insert(0, str(LEDGER.parent))
    import ledger as official
    require(Path(official.__file__).resolve() == LEDGER, "ORIGINAL_SHARED_LEDGER_IMPORT_REQUIRED")
    return official


def snapshot(ctl):
    return {"raw": {name: ledger.read(ctl / name) for name in ledger.NAMES}}


def private_transaction(case, mode):
    ctl = case / "control"
    work = case / "transaction"
    require(case.resolve() == case and case.parent == HERE and case.name.startswith(PRIVATE_SUFFIX) and
            ctl.resolve() == ctl and ctl != CONTROL and work.resolve() == work, "PRIVATE_REHEARSAL_PATH_ONLY")
    with ledger.writer(work):
        if mode == "recover":
            return ledger.recover(ctl, work)
        def interrupt(name):
            if name == ledger.PROGRESS and mode == "crash":
                os._exit(79)
        commit = FunctionType(ledger.commit.__code__, vars(ledger) | {"changes": change}, ledger.commit.__name__,
                              ledger.commit.__defaults__)
        return commit(ctl, work, snapshot(ctl), actual_review(), before_replace=interrupt)


def rehearse():
    case = Path(mkdtemp(prefix=PRIVATE_SUFFIX, dir=HERE)).resolve()
    ctl = case / "control"
    ctl.mkdir()
    before = snapshot(CONTROL)
    for name, raw in before["raw"].items():
        ledger.durable(ctl / name, raw)
    for mode, expected in (("crash", 79), ("recover", 0), ("replay", 0)):
        run = subprocess.run([sys.executable, "-B", __file__, "_private", str(case), mode],
                             capture_output=True, text=True, timeout=30)
        require(run.returncode == expected, f"Unexpected private journal status: {mode}, {run.stderr}")
        if mode == "crash":
            require((case / "transaction/active.json").is_file() and
                    (ctl / ledger.PROGRESS).read_bytes() == before["raw"][ledger.PROGRESS] and
                    (ctl / ledger.EVENTS).read_bytes() != before["raw"][ledger.EVENTS], "REAL_PARTIAL_WRITE_NOT_OBSERVED")
        else:
            require(json.loads(run.stdout) == (["price77.20201231.verified-existing-six"] if mode == "recover" else []),
                    "PRIVATE_RECOVERY_OR_IDEMPOTENT_REPLAY_FAILED")
    after = snapshot(ctl)["raw"]
    before_p, after_p = (json.loads(value[ledger.PROGRESS]) for value in (before["raw"], after))
    require(after_p[AXIS]["accepted_keys"] == 228338 and len(after_p[AXIS]["accepted_buckets"]) == 51 and
            all(before_p[k] == after_p[k] for k in before_p if k not in (AXIS, "at")) and
            after[ledger.INDEX] == before["raw"][ledger.INDEX] and
            len(after[ledger.EVENTS].splitlines()) == len(before["raw"][ledger.EVENTS].splitlines()) + 1,
            "PRIVATE_TRANSACTION_CHANGED_OTHER_SCOPES_OR_WRONG_COUNTS")
    unchanged = snapshot(CONTROL) == before
    require(unchanged, "SHARED_FORMAL_BOOKS_CHANGED_DURING_REHEARSAL")
    result = {"status": "PRIVATE_SIX_BUCKET_PRICE77_RECOVERY_REPLAY_VERIFIED", "at": ledger.now(),
              "buckets": list(BUCKETS), "keys_after": 228338, "unique_new_events": 1, "repeat_added": 0,
              "actual_interrupted_child_exit": 79, "private_books": {name: pin(ctl / name) for name in ledger.NAMES},
              "shared_books_untouched": unchanged, "formal_written": False}
    ledger.durable(case / "RESULT.json", ledger.wire(result))
    print(json.dumps(pin(case / "RESULT.json"), ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("rehearse")
    inner = sub.add_parser("_private")
    inner.add_argument("case", type=Path)
    inner.add_argument("action", choices=("crash", "recover", "replay"))
    args = parser.parse_args()
    ledger = load_original()
    if args.mode == "rehearse":
        rehearse()
    else:
        print(json.dumps(private_transaction(args.case, args.action), ensure_ascii=False))

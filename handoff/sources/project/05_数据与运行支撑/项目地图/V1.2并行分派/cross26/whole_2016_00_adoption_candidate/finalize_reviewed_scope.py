"""Accept the exact Cross26 historical state scope after an original independent review."""

import argparse
import fcntl
import json
from pathlib import Path
import subprocess
import time

import adopt as A


C = A.C
HERE = Path(__file__).resolve().parent
READY = HERE / "moderator_follow/REVIEW_READY.json"
AUTHORIZATION = (C.LANES.parent / "同步记录" / "2026-12-08_V1.2全流程Goal启动和首批回执.json")
REVIEW_FIELDS = {
    "queue": "queue",
    "segment_completions": "segment_completions",
    "same_inode_release": "same_inode_release",
    "price77_formal_predecessor": "price77_formal_predecessor",
    "full_check": "independent_full_check",
    "collection": "collection",
    "market_source_clock": "market_source_clock",
    "prespecified_state_samples": "prespecified_state_samples",
    "keys": "keys",
    "states": "states",
    "finite_arithmetic_sample_cases": "finite_arithmetic_sample_cases",
}


def root_payload():
    ready = C.read(C.pin(READY), READY)
    run = ready["collect_run"]
    review_dir = HERE / "review-001"
    wait_ref, wait = A.actual_wait(review_dir, A.review_argv(run), run)
    review = C.read(wait["stdout"], review_dir / "stdout")
    A.need(ready["status"] == "CROSS26_2016_00_ORIGINAL_COLLECTION_AND_INDEPENDENT_REVIEW_READY"
           and ready["scope"] == review["scope"] == C.SCOPE
           and ready["independent_review_wait"] == wait_ref and ready["independent_review"] == wait["stdout"]
           and wait["native_exit"] == 0 and C.review_native(run) == review
           and review["status"] == "PASS_2016_00_ORIGINAL_16_AB_AND_FULL_CHECK"
           and review["keys"] == C.KEYS and review["prespecified_state_samples"] == C.SAMPLES
           and review["states"] == C.STATES and review["market_source_clock"] == C.CLOCK
           and review["finite_arithmetic_sample_cases"] == 0 and review["strict_historical_PIT"] is False,
           "ORIGINAL_CROSS26_INDEPENDENT_REVIEW_MUST_PASS")
    authorization = C.pin(AUTHORIZATION)
    source = C.read(authorization, AUTHORIZATION)
    A.need(source["chat_id"] == C.COORDINATOR and source["goal"] == "active"
           and source["project_state"] == "implementation"
           and (source["definitions"], source["components"]) == (527, 578),
           "ORIGINAL_V12_GOAL_ACTIVATION_REQUIRED")
    snapshot = A.S.snapshot(A.CTL)["raw"]
    base = {name: C.pin(A.CTL / name) for name in A.L.NAMES}
    A.need(all(ref["sha256"] == A.L.sha(snapshot[name]) for name, ref in base.items())
           and not (A.JOURNAL / "active.json").exists(), "EXACT_STABLE_THREE_BOOK_BASELINE_REQUIRED")
    events = [json.loads(line).get("task_id") for line in snapshot[A.L.EVENTS].splitlines()]
    A.need(all(events.count(task) == 1 for task in C.PRICE_TASKS)
           and C.SCOPE not in events, "REQUIRE_PRICE77_PREDECESSOR_AND_UNPOSTED_CROSS26")
    return {
        "status": "ROOT_CROSS26_2016_00_STRUCTURE_AND_FIXED_CASES_ADOPTED",
        "issuer_chat": C.COORDINATOR, "at": A.L.now(), "scope": C.SCOPE,
        "collect_run": run, "independent_native_review_wait": wait_ref,
        "independent_native_review": wait["stdout"], "authorization_source": authorization,
        "baseline_books": base, "accepted_usable_factor_definitions": 0,
        "all_keys_independent_arithmetic": False, "full_reference_pool_confirmed": False,
        "efficacy_authorized": False, "strict_historical_PIT": False,
    } | {field: review[key] for field, key in REVIEW_FIELDS.items()}


def post(wait_seconds):
    A.coordinator()
    deadline = time.monotonic() + wait_seconds
    with (READY.parent / "accept.lock").open("a+b") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        while not READY.is_file():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {"status": "WAIT_FOR_ACTUAL_CROSS26_ORIGINAL_REVIEW", "formal_write": False}, 75
            time.sleep(min(10, remaining))
        if A.ROOT.is_file():
            approval = C.pin(A.ROOT)
        else:
            approval = A.save(A.ROOT, root_payload())
        argv = [str(C.NATIVE), "-B", str(HERE / "adopt.py"), "post-once", approval["sha256"]]
        code = subprocess.run(argv, cwd=C.PROJECT, check=False).returncode
        if code != 0:
            return {"status": "ACTUAL_CROSS26_FORMAL_POST_FAILURE_PRESERVED", "native_exit": code}, code
        final = C.pin(A.POSTED)
        result = C.read(final, A.POSTED)
        A.need(result["status"] == "PASS_2016_00_CROSS26_FORMAL_READBACK" and result["root_approval"] == approval
               and result["actual_added_keys"] == C.KEYS and result["independent_fixed_states"] == C.SAMPLES
               and result["finite_arithmetic_samples"] == 0, "CROSS26_FORMAL_RESULT_INCONSISTENT")
        return {"status": result["status"], "formal_readback": final}, 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    A.need(args.wait_seconds >= 0, "NONNEGATIVE_WAIT_REQUIRED")
    outcome, status = post(args.wait_seconds)
    print(json.dumps(outcome, ensure_ascii=False))
    raise SystemExit(status)

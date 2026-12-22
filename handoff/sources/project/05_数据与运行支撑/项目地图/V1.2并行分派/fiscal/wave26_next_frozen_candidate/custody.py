"""Validate the exact Fiscal126 and PRICE77 fixed-endpoint final readbacks."""
from datetime import datetime
import json
from pathlib import Path
import sys

import preflight as F

P, need, bound = F.P, F.require, F.bound
W25_ADOPT = F.W25_ADOPT
PRICE_DIR = F.PRICE77 / "adoption_candidate"
PRICE_ATTEMPTS = F.PRICE77 / "attempts"
PRICE_DRIVER_SHA = "c721366285fe8ade46597385df33e500394115f10bea9567339ce4b6b2bfffc4"
PRICE_PROOF_SHA = "e57085fb818df799f3400cc5480aa2ad904feb07827fe99e51001b13453dc7e7"
PRICE_TASK = "price77.20201231.remaining-nine-64-fixed-endpoint"
PRICE_SCHEMA = "PRICE77_REMAINING_NINE_FIXED_ENDPOINT_20201231_V1"
PRICE_STATUS = "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
PRICE_EVENT = "PRICE77_FIXED_ENDPOINT_LIMITED_BATCH_ACCEPTED_V1"
PRICE_AXIS = "PRICE77_fixed_seed_single_endpoint_current"
OWNER = "REF_REDACTED"
GROUPS = ((4, 15), (44, 21), (13, 56), (34, 33), (37,))
NUMBERS = [bucket for group in GROUPS for bucket in group]


class Waiting(ValueError):
    pass


def ordered(*values):
    times = list(map(datetime.fromisoformat, values))
    need(all(value.utcoffset() is not None for value in times) and times == sorted(times),
         "WAVE26_PREDECESSOR_TIME_ORDER_DRIFT")


def zero(v):
    return type(v) is int and v == 0


def same_inode(doc):
    return {key: doc[key] for key in ("path", "device", "inode")}


def closed(row, lock):
    return (same_inode(row) == lock and row["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and row["acquired"] is row["closed"] is True)


def formal_owner(ref, root):
    path = Path(ref["path"])
    need(path.parent.parent == root and path.parent.name in ("post-001", "post-002") and path.name == "POST_WAIT.json",
         "EXACT_ORIGINAL_FORMAL_OWNER_REQUIRED")
    return path.parent


def receipt(path, ref):
    need(Path(ref["path"]) == path, "WAVE26_EXACT_RECEIPT_PATH_REQUIRED:" + str(path))
    return P.exact(path, ref)


def logs(board, wait, prefix):
    for stream in ("stdout", "stderr"):
        need(P.pin(board / f"{prefix}.{stream}") == wait[stream], "WAVE26_ACTUAL_FORMAL_LOG_DRIFT")


def wave25_final(observed, expected_lock):
    if observed["status"] == "PRESERVE_WAVE25_NATIVE_FAILURE":
        raise ValueError("PRESERVE_WAVE25_NATIVE_FAILURE:" + str(observed["exit"]))
    if observed["status"] != "WAVE25_REAL_FORMAL126_AB_AND_SAME_INODE_OBSERVED":
        raise Waiting("WAIT_WAVE25_ACTUAL_AB_FORMAL126_AND_SAME_INODE_RELEASE")
    final = receipt(W25_ADOPT / "FINAL_READBACK.json", observed["final"])
    native = receipt(F.W25_BOARD / "NATIVE_TERMINAL_READBACK.json", final["native_readback"])
    acceptance = receipt(W25_ADOPT / "FORMAL_ACCEPTANCE.json", final["formal_receipt"])
    adopted_native = receipt(W25_ADOPT / "NATIVE_TERMINAL_READBACK.json", acceptance["actual_native_terminal"])
    wait = receipt(F.W25_BOARD / "WAIT.json", observed["actual_parent_wait"])
    launch = receipt(F.W25_BOARD / "LAUNCH.json", wait["launch"])
    native_release = receipt(F.W25_BOARD / "SAME_INODE_RELEASE.json", observed["same_inode_release"])
    logs(F.W25_BOARD, wait, "native")
    need(final["status"] == "WAVE25_FISCAL126_READBACK" and final["scope"] == F.PRIOR
         and final["native_wait"] == native["parent_actual_wait"] == native_release["native_parent_wait"] == observed["actual_parent_wait"]
         and final["same_inode_release"] == native["release"] == observed["same_inode_release"]
         and adopted_native["original_launch"] == wait["launch"]
         and adopted_native["production_verification"] == native["production_verification"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == wait["scope"] == F.PRIOR
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and launch["pid"] == wait["pid"] and launch["identity"][0] == wait["pid"]
         and launch["argv"] == [sys.executable, "-B", "-u", str(F.W25 / "managed.py"), "run",
                                 launch["staged"]["sha256"], launch["order"]["sha256"]]
         and closed(native_release, expected_lock), "WAVE26_WRONG_WAVE25_ACTUAL_NATIVE_OWNER_OR_INODE")
    board = formal_owner(final["post_wait"], W25_ADOPT)
    post = receipt(board / "POST_WAIT.json", observed["post_wait"])
    post_launch = receipt(board / "POST_LAUNCH.json", post["launch"])
    intent = receipt(board / "POST_INTENT.json", post["intent"])
    logs(board, post, "post")
    original_argv = [sys.executable, "-B", str(W25_ADOPT / "adopt.py"), "attempt-001", "post",
                     final["adoption_binding"]["sha256"], final["independent_review"]["sha256"]]
    returned = json.loads((board / "post.stdout").read_bytes().strip().splitlines()[-1])
    need(post["scope"] == intent["scope"] == post_launch["scope"] == F.PRIOR
         and post["source"] == "ACTUAL_PARENT_WAIT" and post_launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and post["role"] == post_launch["role"] == intent["role"] == "FORMAL_FISCAL_POST" and zero(post["exit"])
         and post_launch["intent"] == post["intent"] and post_launch["pid"] == post["pid"] == post_launch["identity"][0]
         and intent["argv"] == post_launch["argv"] == original_argv
         and intent["binding"] == final["adoption_binding"] and intent["review"] == final["independent_review"]
         and intent["native_readback"] == final["native_readback"]
         and (returned == final["formal_receipt"] or returned.get("receipt") == final["formal_receipt"]),
         "WAVE26_WRONG_WAVE25_FORMAL_NATIVE_LINEAGE")
    for phase, ref in observed["actual_AB"].items():
        owner = F.BASE_HOME / "run-001"
        native_info = native["native"][phase]
        stopped = receipt(owner / (phase + ".exit.json"), ref)
        started = receipt(owner / (phase + ".launch.json"), native_info["launch"])
        identity = receipt(owner / (phase + ".identity.json"), native_info["identity"])
        need(stopped["source"] == "OWN_SUBPROCESS_WAIT" and zero(stopped["exit_code"])
             and started["pid"] == stopped["pid"] == identity["pid"] == native_info["pid"]
             and identity["ppid"] == wait["pid"] and started["argv_sha256"] == stopped["argv_sha256"],
             "WAVE26_WRONG_WAVE25_REAL_A_OR_B:" + phase)
    need(set(observed["actual_AB"]) == {"compute", "check"}
         and observed["formal_event"] == final["formal_event"], "WAVE26_WRONG_WAVE25_FORMAL126_EVENT")
    ordered(launch["at"], wait["at"], native_release["closed_at"], intent["at"], post_launch["at"], post["at"], final["at"])
    return {"final": observed["final"], "formal": final["formal_receipt"], "native": final["native_readback"],
            "native_wait": observed["actual_parent_wait"], "native_ab": observed["actual_AB"],
            "post_wait": observed["post_wait"], "release": observed["same_inode_release"],
            "formal_at": final["at"], "actual_709_read_ledger": observed["actual_709_prepared_reads"]}


def exact_price_scope(final, proof, axis, event, fiscal):
    counts = (len(set(axis["accepted_buckets"])), axis["accepted_keys"], axis["accepted_natives"],
              axis["independent_numeric_cases"] + axis["independent_nonfinite_cases"])
    fiscal_chain = proof["prior"]["fiscal126"]
    need(final["status"] == PRICE_STATUS and final["scope"] == PRICE_SCHEMA and final["formal_written"] is True
         and final["fullhistory"] is final["effects"] is final["all77_independent_arithmetic"] is False
         and (final["accepted_buckets"], final["accepted_keys"], final["added_keys"]) == (64, 277130, 33170)
         and counts == (64, 277130, 2590, 5180) and sorted(axis["accepted_buckets"]) == list(range(64))
         and (axis["planned_keys"], axis["planned_natives"]) == (277130, 2590)
         and axis["all_dates_complete"] is axis["all77_independent_arithmetic"] is False
         and (proof["keys"], proof["natives"], proof["finite"] + proof["nonfinite"]) == (33170, 310, 620)
         and final["numeric_samples"] == proof["finite"] and final["nonfinite_samples"] == proof["nonfinite"]
         and event == final["formal_event"] and event["evidence"] == proof and event["task_id"] == PRICE_TASK
         and event["event"] == PRICE_EVENT and event["period"] == "20201231" and event["fixed_endpoint_only"] is True
         and event["fullhistory"] is event["all77_independent_arithmetic"] is event["effects"] is False
         and event["buckets"] == NUMBERS == [row["bucket"] for row in proof["rows"]]
         and (event["accepted_keys"], event["added_keys"], event["independent_numeric_cases"],
              event["independent_nonfinite_cases"]) == (277130, 33170, proof["finite"], proof["nonfinite"])
         and {k: fiscal_chain[k] for k in ("final", "post_wait", "same_inode_release")}
         == {"final": fiscal["final"], "post_wait": fiscal["post_wait"], "same_inode_release": fiscal["release"]},
         "WAVE26_WRONG_PRICE77_64_QUADRUPLE_BUCKETS_OR_SAME_WAVE25_LINEAGE")
    need([b["batch"] for b in proof["batches"]] == [f"batch-{i:02}" for i in range(1, 6)]
         and [tuple(r["bucket"] for r in b["terminal"]["accepted"]) for b in proof["batches"]] == list(GROUPS),
         "WAVE26_WRONG_PRICE77_ORIGINAL_FIVE_BATCH_SEQUENCE")
    return counts


def price77_final(state, fiscal, lock):
    final_path = PRICE_DIR / "FINAL_READBACK.json"
    if not final_path.is_file():
        raise Waiting("WAIT_ACTUAL_PRICE77_64_FORMAL_READBACK_AND_SAME_INODE_RELEASE")
    driver = P.pin(PRICE_DIR / "adopt.py")
    collector = P.pin(PRICE_DIR / "native_proof.py")
    need(driver["sha256"] == PRICE_DRIVER_SHA and collector["sha256"] == PRICE_PROOF_SHA,
         "WAVE26_PRICE77_ADOPTION_CODE_DRIFT")
    final_ref = P.pin(final_path)
    final = bound(final_ref)
    plan = receipt(PRICE_DIR / "PLAN.json", final["plan"])
    proof = plan["proof"]
    need(plan["schema"] == PRICE_SCHEMA and plan["issuer_chat"] == OWNER and plan["entry"] == driver
         and plan["native_proof_entry"] == collector and plan["after"] == final["books"]
         and plan["event"] == final["formal_event"] and proof["same_inode"] == lock,
         "WAVE26_WRONG_PRICE77_ROOT_PLAN_AND_PRODUCTION_INODE")
    rows = (F.CONTROL / F.BOOKS[1]).read_bytes().splitlines()
    events = [row for line in rows if (row := json.loads(line)).get("task_id") == PRICE_TASK]
    need(len(events) == 1, "WAVE26_PRICE77_FORMAL_EVENT_MUST_BE_UNIQUE")
    axis = bound(state["formal_books"][F.BOOKS[0]])[PRICE_AXIS]
    counts = exact_price_scope(final, proof, axis, events[0], fiscal)
    physical = []
    last_at = fiscal["formal_at"]
    last_release = fiscal["release"]
    for item in proof["batches"]:
        home = PRICE_ATTEMPTS / item["batch"] / "controller_launch"
        stage_home = PRICE_ATTEMPTS.parent / "staged" / item["batch"]
        native = item["terminal"]
        w = receipt(home / "WAIT.json", native["parent_wait"])
        launch = receipt(home / "LAUNCH.json", w["launch"])
        stage = receipt(stage_home / "STAGING.json", native["stage"])
        order = receipt(stage_home / "CONTROLLER_ORDER.json", native["order"])
        rel = receipt(home / "SAME_INODE_RELEASE.json", item["release"])
        predecessor = stage["input"]["predecessor_old_pair"]
        logs(home, w, "native")
        need(w["source"] == "ACTUAL_PARENT_WAIT" and zero(w["native_exit"]) and native["same_inode"] == lock
             and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == w["pid"] == launch["identity"][0]
             and launch["scope"] == w["scope"] == native["scope"]
             and launch["stage"] == native["stage"] and launch["order"] == native["order"]
             and predecessor["same_inode_release"] == order["previous_real_release"] == last_release
             and predecessor["fiscal126"] == proof["prior"]["fiscal126"]
             and native["status"] == "PASS_PRICE77_REMAINING_BATCH_ACTUAL_TERMINAL"
             and native["scope"] == "PRICE77_FIXED_ENDPOINT_REMAINING_NINE_" + item["batch"]
             and native["accepted"] == rel["accepted"] and rel["native_parent_wait"] == native["parent_wait"]
             and rel["closed_at"] == item["closed_at"] and closed(rel, lock),
             "WAVE26_WRONG_PRICE77_NATIVE_TERMINAL_OR_RELEASE:" + item["batch"])
        ordered(last_at, launch["at"], w["at"], rel["acquired_at"], rel["closed_at"])
        physical.append({"batch": item["batch"], "actual_parent_wait": native["parent_wait"],
                         "release": item["release"], "stage": native["stage"], "order": native["order"]})
        last_at = rel["closed_at"]
        last_release = item["release"]
    need(final["same_inode_release"] == physical[-1]["release"] == proof["same_inode_release"]
         and proof["closed_at"] == last_at, "WAVE26_WRONG_LAST_PRICE77_ORIGINAL_BATCH_RELEASE")
    board = formal_owner(final["post_wait"], PRICE_DIR)
    wait = receipt(board / "POST_WAIT.json", final["post_wait"])
    launch = receipt(board / "POST_LAUNCH.json", wait["launch"])
    formal_release = receipt(board / "FORMAL_SAME_INODE_RELEASE.json", final["formal_same_inode_release"])
    logs(board, wait, "post")
    stdout = bound(wait["stdout"])
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and launch["scope"] == wait["scope"] == PRICE_SCHEMA and zero(wait["exit"])
         and wait["pid"] == launch["pid"] == launch["identity"][0]
         and launch["plan"] == formal_release["plan"] == stdout["plan"] == final["plan"]
         and launch["argv"] == [sys.executable, "-B", str(PRICE_DIR / "adopt.py"), "post",
                                final["plan"]["sha256"], board.name]
         and closed(formal_release, lock) and formal_release["launch"] == wait["launch"]
         and stdout["production_release"] == final["formal_same_inode_release"] and stdout["formal_event"] == events[0],
         "WAVE26_WRONG_PRICE77_FORMAL_PARENT_OR_RELEASE")
    need(plan["at"] == events[0]["at"], "WAVE26_PRICE77_EVENT_AND_PLAN_TIME_DRIFT")
    ordered(last_at, plan["at"], launch["at"], formal_release["acquired_at"], formal_release["closed_at"], wait["at"])
    return {"final": final_ref, "plan": final["plan"], "post_wait": final["post_wait"], "batches": physical,
            "formal_same_inode_release": final["formal_same_inode_release"], "closed_at": formal_release["closed_at"],
            "formal_post_wait_at": wait["at"], "formal_axis_counts": list(counts)}


def ready(state):
    lock = state["active_production_openers"]
    need(lock["descriptor_acquired"] is False, "WAVE26_READ_ONLY_LOCK_OBSERVATION_REQUIRED")
    fiscal = wave25_final(state["prior_actual"], lock["same_inode"])
    need((state["observed_official"]["months"], state["observed_official"]["keys"]) == F.EXPECTED_BASE,
         "WAVE26_EXACT_CURRENT_FORMAL126_REQUIRED")
    price = price77_final(state, fiscal, lock["same_inode"])
    if lock["current_open_pids"]:
        raise Waiting("WAIT_NO_OTHER_PRODUCTION_INODE_OPENERS")
    if not state["capacity_at_preview"]["headroom_passed"]:
        raise Waiting("WAIT_WAVE26_ORIGINAL_CAPACITY_FLOOR")
    return {"fiscal126": fiscal, "price77_64": price, "same_inode": lock["same_inode"],
            "cross_release_at": price["formal_post_wait_at"], "queue": state["queue"],
            "current_bookkeeping": {"books": state["formal_books"], "fiscal_official": state["observed_official"]}}

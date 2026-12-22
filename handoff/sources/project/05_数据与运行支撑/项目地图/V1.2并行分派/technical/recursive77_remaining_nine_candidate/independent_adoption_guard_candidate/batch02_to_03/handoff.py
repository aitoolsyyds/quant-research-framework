"""Observe the batch-02 original close and validate the actual subsequent batch-03 control binding."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import body_annex
from guard import BATCHES, DATE, NINE, frozen, guard_project, native, need, raw_pin, read

PRIOR, NEXT = "batch-02", "batch-03"
SEALED_PREVIEW = HERE / "BATCH03_FROZEN_PREVIEW.json"
PREVIEW_SHA = "b3bec3d6fd85d41aba963d4c32d5dcc381c3ef4b322414ce05b3822827c90f4f"


def terminal_presence(batch):
    board = NINE / "attempts" / batch / "controller_launch"
    control = {
        "parent": board / "WAIT.json",
        "release": board / "SAME_INODE_RELEASE.json",
        "follower": NINE / "moderator_follow_batches" / batch / "FINAL_READBACK.json",
    }
    for k in BATCHES[batch]:
        folder = board / f"bucket_{k:02d}"
        control[f"A{k:02d}"] = folder / "WAIT.json"
        control[f"B{k:02d}"] = folder / "INDEPENDENT_REVIEW.json"
    return control, [name for name, path in control.items() if not path.is_file()]


def verify_pair_scope(stage, batch, freeze):
    group = list(BATCHES[batch])
    target = f"PRICE77_FIXED_ENDPOINT_REMAINING_NINE_{batch}"
    plan_dir = NINE / "attempts" / batch / "buckets"
    wanted = {row["bucket"]: row for row in freeze["buckets"]}
    need(stage["scope"] == target and stage["input"]["scope"]
         == {"selection": group, "caps_from_original": freeze["first_candidate"]["caps_from_original"],
             "endpoint": DATE, "full_history": False}
         and stage["plan_path"] == str(plan_dir)
         and stage["input"]["buckets"] == [wanted[k] for k in group]
         and stage["formal_write"] is False, "PRICE77_NEXT_HANDOFF_EXACT_FIXED_ENDPOINT_STAGE_REQUIRED")


def compare_stage(observed, expected):
    need(observed == expected, "PRICE77_NEXT_HANDOFF_STAGE_OR_PREDECESSOR_DRIFT")


def expected_next_stage(prior_stage, prior_follower, prior_release, freeze):
    refs = prior_stage["input"]["predecessor_old_pair"]
    wanted = {row["bucket"]: row for row in freeze["buckets"]}
    ahead = list(BATCHES[NEXT])
    return prior_stage | {
        "scope": f"PRICE77_FIXED_ENDPOINT_REMAINING_NINE_{NEXT}",
        "plan_path": str(NINE / "attempts" / NEXT / "buckets"),
        "input": prior_stage["input"] | {
            "scope": prior_stage["input"]["scope"] | {"selection": ahead},
            "buckets": [wanted[k] for k in ahead],
            "predecessor_old_pair": refs | {
                "prior_nine_batch": prior_follower["original_terminal"],
                "same_inode_release": prior_follower["same_inode_release"],
                "closed_at": prior_release["closed_at"]},
        },
    }


def preview():
    guard_project()
    fref, freeze, _, c98 = frozen()
    want = {r["bucket"]: r for r in freeze["buckets"]}
    c98_by = {r["bucket"]: r for r in c98["buckets"]}
    expected = [[28, 4, 44, 13, 34], [31, 15, 21, 56, 33, 37]]
    lanes = [lane["remaining_in_original_order"] for lane in freeze["lanes"]]
    need(lanes == expected and BATCHES[PRIOR] == (lanes[0][2], lanes[1][2])
         and BATCHES[NEXT] == (lanes[0][3], lanes[1][3]), "PRICE77_NEXT_HANDOFF_ORIGINAL_C100_LANE_ORDER_DRIFT")
    prior_ref, prior_stage = read(NINE / "staged" / PRIOR / "STAGING.json")
    verify_pair_scope(prior_stage, PRIOR, freeze)
    prior_order_ref, prior_order = read(NINE / "staged" / PRIOR / "CONTROLLER_ORDER.json")
    runtime = native.managed.runtime(PRIOR)
    _, prior_lease = read(runtime.BOARD / "LEASE.json")
    runtime.check_order(prior_order, prior_stage, prior_ref, prior_lease["at"])
    need(prior_lease["stage"] == prior_ref and prior_lease["order"] == prior_order_ref,
         "PRICE77_NEXT_HANDOFF_PRIOR_RUNNING_STAGE_CHANGED")
    declared = native.priority.overall(prior_lease["same_inode"])
    actual_floor = prior_stage["input"]["predecessor_old_pair"]
    need(all(actual_floor[k] == declared[k] for k in native.CHRONOLOGY),
         "PRICE77_NEXT_HANDOFF_ORIGINAL_DECLARATION_OR_FORMAL_UPSTREAM_DRIFT")
    planned = []
    for k in BATCHES[NEXT]:
        r = want[k]
        plan = c98_by[k]
        refs = [a["frozen_body_reference"] for a in r["d74"]["prepared_parts"]]
        need(plan["lane"] == r["lane"] and plan["keys"] == r["keys"] == 107 * r["target_natives"]
             and plan["key_sha256"] == r["frozen_key_sha256"]
             and plan["encoded_bytes"] == r["bytes_planned_first_consumer_pass"]
             and plan["authorized_parts_candidate"] == refs,
             "PRICE77_NEXT_HANDOFF_C98_FROZEN_BUCKET_SCOPE_DRIFT")
        planned.append({"bucket": k, "lane": r["lane"], "natives": r["target_natives"], "keys": r["keys"],
                        "endpoint_key_sha256": r["frozen_key_sha256"], "prepared_parts": len(refs),
                        "prepared_encoded_bytes": r["bytes_planned_first_consumer_pass"],
                        "fixed_samples_expected": 2 * r["target_natives"]})
    need((sum(z["keys"] for z in planned), sum(z["fixed_samples_expected"] for z in planned),
          sum(z["prepared_parts"] for z in planned)) == (7811, 146, 21), "PRICE77_NEXT_HANDOFF_CENSUS_COUNTS")
    _, pending = terminal_presence(PRIOR)
    next_home = NINE / "staged" / NEXT
    return {"status": "PRICE77_BATCH03_FROZEN_METADATA_PREVIEW_ONLY", "fixed_endpoint": DATE, "frozen": fref,
            "observed_at": datetime.now(timezone.utc).isoformat(), "prior_stage": prior_ref, "prior_order": prior_order_ref,
            "original_lane_remaining_at_batch03": [r[3:] for r in lanes], "batch03": planned,
            "batch02_authoritative_terminal_parts_pending": pending, "batch03_stage_present": (next_home / "STAGING.json").is_file(),
            "batch03_order_present": (next_home / "CONTROLLER_ORDER.json").is_file(),
            "production_lock_opened": False, "producer_body_reads": 0, "formal_credit": 0}


def completed_handoff():
    refs, missing = terminal_presence(PRIOR)
    if missing:
        return {"status": "PRICE77_BATCH02_WAIT_FOR_ACTUAL_CONTROL_TERMINALS", "pending": missing,
                "formal_credit": 0}, 75
    verified = body_annex.first_pass(PRIOR)
    _, freeze, _, _ = frozen()
    _, frozen_preview = raw_pin(SEALED_PREVIEW, PREVIEW_SHA)
    current = json.loads(frozen_preview)
    need(current["status"] == "PRICE77_BATCH03_FROZEN_METADATA_PREVIEW_ONLY" and current["fixed_endpoint"] == DATE,
         "PRICE77_NEXT_HANDOFF_WRONG_PREEXISTING_STAGE_PREVIEW")
    actual_release = body_annex.exact_doc(verified["actual_release"], refs["release"])
    body = body_annex.exact_doc(verified["follower"], refs["follower"])
    prior_stage = read(Path(current["prior_stage"]["path"]), current["prior_stage"])[1]
    expected = expected_next_stage(prior_stage, body, actual_release, freeze)
    verify_pair_scope(expected, NEXT, freeze)
    need(expected["input"]["predecessor_old_pair"]["same_inode_release"] == verified["actual_release"],
         "PRICE77_NEXT_HANDOFF_EXPECTED_ACTUAL_RELEASE_NOT_COPIED")
    target = NINE / "staged" / NEXT / "STAGING.json"
    order = target.with_name("CONTROLLER_ORDER.json")
    base = {"endpoint": DATE, "batch02": verified, "batch03": current["batch03"], "expected_stage": expected,
            "expected_prior_release": verified["actual_release"], "formal_credit": 0}
    if not target.is_file():
        need(not order.exists(), "PRICE77_NEXT_HANDOFF_ORDER_EXISTS_WITHOUT_STAGE")
        return base | {"status": "PRICE77_BATCH02_ACTUAL_CLOSE_PROVED_BATCH03_STAGE_NOT_YET_WRITTEN"}, 0
    stage_ref, stage = read(target)
    compare_stage(stage, expected)
    base["actual_next_stage"] = stage_ref
    if not order.is_file():
        return base | {"status": "PRICE77_BATCH03_ACTUAL_STAGE_BINDS_BATCH02_REAL_CLOSE"}, 0
    order_ref, auth = read(order)
    runner = native.managed.runtime(NEXT)
    launch_path = runner.BOARD / "LAUNCH.json"
    lease_path = runner.BOARD / "LEASE.json"
    live_role = {}
    if lease_path.is_file():
        lease_ref, lease = read(lease_path)
        launch_ref, launch = read(launch_path)
        need(lease["stage"] == launch["stage"] == stage_ref and lease["order"] == launch["order"] == order_ref
             and lease["same_inode"] == auth["same_inode"] and launch["pid"] == lease["pid"]
             and lease["identity"] == launch["identity"] and launch["source"] == "ACTUAL_CHILD_LAUNCH",
             "PRICE77_NEXT_HANDOFF_ACTUAL_LEASE_OR_LAUNCH_DRIFT")
        live_role = {"parent_launch": launch_ref, "lease": lease_ref, "parent_pid": lease["pid"]}
    runner.check_order(auth, stage, stage_ref, read(lease_path)[1]["at"] if live_role else auth["start_at"])
    return base | {"status": "PRICE77_BATCH03_ACTUAL_STAGE_AND_ORDER_BIND_BATCH02_TRUE_CLOSE",
                   "actual_next_order": order_ref, "actual_next_admission_metadata": live_role}, 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preview", "closed"))
    opt = parser.parse_args()
    if opt.mode == "preview":
        print(json.dumps(preview(), ensure_ascii=False, indent=2))
        return 0
    result, exit_code = completed_handoff()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return exit_code


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (KeyError, OSError, RuntimeError, ValueError) as issue:
        print(json.dumps({"status": "PRICE77_NEXT_HANDOFF_REFUSED", "reason": str(issue), "formal_credit": 0}, ensure_ascii=False))
        raise SystemExit(2)

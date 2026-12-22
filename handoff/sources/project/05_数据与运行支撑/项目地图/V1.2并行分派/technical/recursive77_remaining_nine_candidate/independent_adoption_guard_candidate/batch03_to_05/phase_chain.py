"""Read-only PRICE77 batch-03, 04 and 05 terminal and successor admission custody."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "batch02_to_03"
sys.path[:0] = [str(PREVIOUS), str(HERE.parent)]
import body_annex
from guard import BATCHES, DATE, NINE, adopt, frozen, guard_project, native, need, raw_pin, read
from handoff import terminal_presence, verify_pair_scope

WAVE = ("batch-03", "batch-04", "batch-05")
PREV_FINAL_SHA = "eae8b82813e6f47b564b016c061f4067bd0b6d667511c99b32d5f4518aa1cd42"
ANNEX_SHA = "583d85898cf73bf9c75e4eede9e9082b4bff0d6f9bd69c09e94b5b3219e7a0a5"
ADOPT_DIR = NINE / "adoption_candidate"
ENTRY = NINE / "managed.py"


def now():
    return datetime.now(timezone.utc).isoformat()


def seed():
    raw_pin(PREVIOUS / "FINAL_READBACK.json", PREV_FINAL_SHA)
    rref, record = read(PREVIOUS / "FINAL_READBACK.json")
    need(record["status"] == "BATCH02_ACTUAL_CLOSE_AND_BATCH03_ACTUAL_ADMISSION_INDEPENDENTLY_SEALED"
         and record["range"] == "PRICE77 fixed endpoint 2020-12-31"
         and record["batch02"]["keys"] == 7490,
         "PRICE77_CHAIN_EXACT_PRECEDING_02_ADMISSION_SEAL_REQUIRED")
    raw_pin(HERE.parent / "body_annex.py", ANNEX_SHA)
    close = body_annex.exact_doc(record["batch02"]["actual_readback"], Path(record["batch02"]["actual_readback"]["path"]))
    admission = body_annex.exact_doc(record["batch03_actual"], PREVIOUS / "BATCH03_ACTUAL_CHILD_ADMISSION.json")
    need(close["source"] == "OWN_SUBPROCESS_WAIT" and native.zero(close["exit"])
         and close["result"]["status"] == "PRICE77_BATCH03_ACTUAL_STAGE_AND_ORDER_BIND_BATCH02_TRUE_CLOSE"
         and admission["independent_handoff_wait"] == record["batch02"]["actual_readback"],
         "PRICE77_CHAIN_EXACT_PRECEDING_ACTUAL_ADMISSION_REQUIRED")
    return rref, close["result"], admission


def plans(freeze, c98):
    rows = {row["bucket"]: row for row in freeze["buckets"]}
    native_rows = {row["bucket"]: row for row in c98["buckets"]}
    lane = [o["remaining_in_original_order"][3:] for o in freeze["lanes"]]
    need(lane == [[13, 34], [56, 33, 37]] and tuple(BATCHES[batch] for batch in WAVE)
         == ((13, 56), (34, 33), (37,)), "PRICE77_CHAIN_REMAINING_C100_ORDER_DRIFT")
    out = {}
    used_parts = set()
    for batch in WAVE:
        target = []
        for k in BATCHES[batch]:
            r = rows[k]
            native_row = native_rows[k]
            refs = [row["frozen_body_reference"] for row in r["d74"]["prepared_parts"]]
            part_paths = {ref["path"] for ref in refs}
            need(native_row["lane"] == r["lane"] and r["keys"] == native_row["keys"] == r["target_natives"] * 107
                 and r["frozen_key_sha256"] == native_row["key_sha256"] and len(native_row["ids"]) == r["target_natives"]
                 and native_row["authorized_parts_candidate"] == refs and len(part_paths) == len(refs)
                 and not part_paths.intersection(used_parts)
                 and native_row["encoded_bytes"] == r["bytes_planned_first_consumer_pass"]
                 and r["route"] == "CANDIDATE_FIRST_PASS_OF_PREPARED_CACHE_ONLY",
                 "PRICE77_CHAIN_ORIGINAL_C98_SCOPE_OR_EXACT_PREPARED_OWNERSHIP")
            used_parts.update(part_paths)
            target.append({"bucket": k, "lane": r["lane"], "natives": r["target_natives"], "keys": r["keys"],
                           "endpoint_key_sha256": r["frozen_key_sha256"], "prepared_parts": len(refs),
                           "prepared_encoded_bytes": r["bytes_planned_first_consumer_pass"],
                           "fixed_samples_expected": r["target_natives"] * 2})
        out[batch] = target
    need(len(used_parts) == 56 and sum(r["keys"] for g in out.values() for r in g) == 18404
         and sum(r["fixed_samples_expected"] for g in out.values() for r in g) == 344,
         "PRICE77_CHAIN_FROZEN_FIVE_BUCKET_CENSUS")
    return out


def compare_stage(observed, expected):
    need(observed == expected, "PRICE77_CHAIN_NEXT_ACTUAL_STAGE_CHANGED_SCOPE_OR_CLOSED_PREDECESSOR")


def successor(prior, following, prior_stage, verified, freeze):
    need((prior, following) in tuple(zip(WAVE, WAVE[1:])), "PRICE77_CHAIN_EXACT_CONSECUTIVE_BATCH_REQUIRED")
    runtime = native.managed.runtime(prior)
    release = body_annex.exact_doc(verified["actual_release"], runtime.BOARD / "SAME_INODE_RELEASE.json")
    follower = body_annex.exact_doc(verified["follower"], NINE / "moderator_follow_batches" / prior / "FINAL_READBACK.json")
    need(follower["batch"] == prior and follower["same_inode_release"] == verified["actual_release"]
         and follower["original_terminal"]["stage"] == raw_pin(runtime.STAGE)[0]
         and follower["original_terminal"]["accepted"] == release["accepted"],
         "PRICE77_CHAIN_ORIGINAL_NATIVE_CLOSE_FOLLOWER_DRIFT")
    wanted = {r["bucket"]: r for r in freeze["buckets"]}
    expected = prior_stage | {
        "scope": f"PRICE77_FIXED_ENDPOINT_REMAINING_NINE_{following}",
        "plan_path": str(NINE / "attempts" / following / "buckets"),
        "input": prior_stage["input"] | {
            "scope": prior_stage["input"]["scope"] | {"selection": list(BATCHES[following])},
            "buckets": [wanted[k] for k in BATCHES[following]],
            "predecessor_old_pair": prior_stage["input"]["predecessor_old_pair"] | {
                "prior_nine_batch": follower["original_terminal"],
                "same_inode_release": verified["actual_release"], "closed_at": release["closed_at"]},
        },
    }
    verify_pair_scope(expected, following, freeze)
    return expected


def admitted(batch, expected, freeze, *, verify_live=False):
    runtime = native.managed.runtime(batch)
    sref, stage = read(runtime.STAGE)
    compare_stage(stage, expected)
    verify_pair_scope(stage, batch, freeze)
    oref, order = read(runtime.ORDER)
    b = runtime.BOARD
    lease_ref, lease = read(b / "LEASE.json")
    parent_ref, parent = read(b / "LAUNCH.json")
    prior_release = stage["input"]["predecessor_old_pair"]["same_inode_release"]
    need(lease["stage"] == parent["stage"] == sref and lease["order"] == parent["order"] == oref
         and lease["same_inode"] == order["same_inode"] and order["previous_real_release"] == prior_release
         and parent["source"] == "ACTUAL_CHILD_LAUNCH" and parent["scope"] == runtime.BINDING
         and parent["pid"] == lease["pid"] and parent["identity"] == lease["identity"]
         and parent["argv"][-5:] == [str(ENTRY), batch, "run", sref["sha256"], oref["sha256"]],
         "PRICE77_CHAIN_NEXT_ACTUAL_PARENT_ORDER_ADMISSION_DRIFT")
    runtime.check_order(order, stage, sref, lease["at"])
    children = []
    for bucket in BATCHES[batch]:
        path = b / f"bucket_{bucket:02d}"
        lr, start = read(path / "LAUNCH.json")
        ir, ident = read(path / "IDENTITY.json")
        need(start["source"] == "ACTUAL_CHILD_LAUNCH" and start["scope"] == ident["scope"] == bucket
             and start["pid"] == ident["pid"] and start["parent_pid"] == ident["parent_pid"] == parent["pid"]
             and ident["stage"] == sref and ident["order"] == oref and ident["same_inode"] == lease["same_inode"]
             and start["argv"][-7:-3] == [str(ENTRY), batch, "child", str(bucket)]
             and start["argv"][-2:] == [sref["sha256"], oref["sha256"]],
             "PRICE77_CHAIN_NEW_ACTUAL_WORKER_SCOPE")
        ran = runtime.process_identity(start["pid"])
        need(not verify_live or ran == tuple(start["identity"]), "PRICE77_CHAIN_NEW_ACTUAL_PID_NOT_LIVE")
        need(ran is None or ran == tuple(start["identity"]), "PRICE77_CHAIN_PID_REUSE_ON_ADMISSION")
        children.append({"bucket": bucket, "pid": start["pid"], "exact_pid_live": ran is not None,
                         "launch": lr, "identity": ir})
    return {"status": "ACTUAL_ADMISSION_BINDS_EXACT_PRECEDING_CLOSED_STAGE", "batch": batch,
            "stage": sref, "order": oref, "lease": lease_ref, "parent_launch": parent_ref, "parent_pid": parent["pid"],
            "same_inode_from_original_receipts": lease["same_inode"], "preceding_real_release": prior_release,
            "children": children, "producer_body_reads": 0, "formal_credit": 0}


def admission_presence(batch):
    rt = native.managed.runtime(batch)
    paths = {"stage": rt.STAGE, "order": rt.ORDER, "lease": rt.BOARD / "LEASE.json",
             "parent": rt.BOARD / "LAUNCH.json"}
    for b in BATCHES[batch]:
        sub = rt.BOARD / f"bucket_{b:02d}"
        paths[f"A{b:02d}_launch"] = sub / "LAUNCH.json"
        paths[f"A{b:02d}_identity"] = sub / "IDENTITY.json"
    return [name for name, path in paths.items() if not path.is_file()]


def preview():
    fref, f, _, c98 = frozen()
    pre_ref, previous, old_admission = seed()
    real = admitted(WAVE[0], previous["expected_stage"], f)
    need(real["parent_pid"] == old_admission["parent"] and real["stage"] == previous["actual_next_stage"]
         and real["order"] == previous["actual_next_order"]
         and {o["bucket"]: o["pid"] for o in real["children"]}
         == {o["bucket"]: o["pid"] for o in old_admission["children"]}, "PRICE77_CHAIN_BATCH03_ADMISSION_PIN")
    return {"status": "PRICE77_LAST_FIVE_BUCKETS_FROZEN_WITH_ORIGINAL_BATCH03_CURRENT_ADMISSION",
            "endpoint": DATE, "frozen": fref, "preceding_02_close": pre_ref, "current_03_admission": real,
            "plans": plans(f, c98), "produced_new_factors": 0, "formal_credit": 0}


def new_closure(batch):
    paths, pending = terminal_presence(batch)
    if pending:
        if paths["parent"].is_file():
            ref, p = read(paths["parent"])
            if p["source"] == "ACTUAL_PARENT_WAIT" and not native.zero(p["native_exit"]):
                return {"status": "PRICE77_CHAIN_ORIGINAL_ACTUAL_FAILURE_PRESERVED", "batch": batch,
                        "original_parent_wait": ref, "original_native_exit": p["native_exit"], "pending": pending,
                        "formal_credit": 0}, 2
        return {"status": "PRICE77_CHAIN_WAIT_FOR_AUTHENTIC_A_B_PARENT_RELEASE_AND_FOLLOWER",
                "batch": batch, "pending": pending, "formal_credit": 0}, 75
    closed = body_annex.first_pass(batch)
    need(closed["fixed_endpoint"] == DATE
         and tuple(r["bucket"] for r in closed["rows"]) == BATCHES[batch],
         "PRICE77_CHAIN_ACTUAL_A_B_BODY_RECEIPT_WRONG_SCOPE")
    return closed, 0


def observe_successor(prior, following):
    proof, code = new_closure(prior)
    if code:
        return proof, code
    _, f, _, _ = frozen()
    stage = read(native.managed.runtime(prior).STAGE)[1]
    expected = successor(prior, following, stage, proof, f)
    missing = admission_presence(following)
    if missing:
        return {"status": "PRICE77_CHAIN_PRIOR_TRUE_CLOSE_NEXT_ADMISSION_PENDING", "batch": following,
                "pending": missing, "prior": proof, "formal_credit": 0}, 75
    confirmed = admitted(following, expected, f)
    return {"status": "PRICE77_CHAIN_TRUE_CLOSE_AND_NEXT_ACTUAL_ADMISSION_VERIFIED",
            "prior_batch": prior, "next": confirmed, "prior": proof, "formal_credit": 0}, 0


def formal():
    path = ADOPT_DIR / "FINAL_READBACK.json"
    if not path.is_file():
        return {"status": "PRICE77_CHAIN_WAIT_FOR_ORIGINAL_64_FORMAL_READBACK", "formal_credit": 0}, 75
    ref, final = read(path)
    plan = body_annex.exact_doc(final["plan"], ADOPT_DIR / "PLAN.json")
    event = final["formal_event"]
    post = Path(final["post_wait"]["path"])
    need(post.parent.parent == ADOPT_DIR and post.parent.name in {"post-001","post-002"}
         and post.name == "POST_WAIT.json", "PRICE77_CHAIN_OFFICIAL_POST_OUTSIDE_ORIGINAL_OWNER")
    wait = body_annex.exact_doc(final["post_wait"], post)
    launch = body_annex.exact_doc(wait["launch"], post.parent / "POST_LAUNCH.json")
    held = body_annex.exact_doc(final["formal_same_inode_release"], post.parent / "FORMAL_SAME_INODE_RELEASE.json")
    report = body_annex.exact_doc(wait["stdout"], post.parent / "post.stdout")
    need(final["status"] == adopt.STATUS and final["formal_written"] is True and final["fullhistory"] is False
         and final["all77_independent_arithmetic"] is False and final["effects"] is False
         and (final["accepted_buckets"], final["accepted_keys"], final["added_keys"]) == (64, 277130, 33170)
         and final["numeric_samples"] + final["nonfinite_samples"] == 620
         and event == plan["event"] == report["formal_event"] and wait["source"] == "ACTUAL_PARENT_WAIT"
         and native.zero(wait["exit"]) and wait["pid"] == launch["pid"]
         and native.priority.released(held, plan["proof"]["same_inode"]) and held["launch"] == wait["launch"]
         and final["same_inode_release"] == plan["proof"]["same_inode_release"]
         and report["plan"] == final["plan"] and final["books"] == plan["after"],
         "PRICE77_CHAIN_FORMAL_PRODUCTION_WAIT_EVENT_OR_RELEASE_DRIFT")
    native.priority.ordered(launch["at"], held["acquired_at"], held["closed_at"], wait["at"])
    ledger = adopt.load_ledger()
    raw = adopt.snapshot(ledger, adopt.CONTROL)
    _, axis = adopt.axis_state(raw, adopt.AFTER)
    need(adopt.selected_events(raw, [adopt.TASK]) == [event], "PRICE77_CHAIN_FORMAL_CURRENT_EVENT_NOT_UNIQUE")
    annex = body_annex.all_first_pass()
    checks = [row for batch in annex["batches"] for row in batch["rows"]]
    need(sum(r["finite"] for r in checks) == final["numeric_samples"]
         and sum(r["nonfinite"] for r in checks) == final["nonfinite_samples"]
         and annex["batches"][-1]["actual_release"] == final["same_inode_release"],
         "PRICE77_CHAIN_FORMAL_POST_AND_INDEPENDENT_AUDIT_SAMPLE_SPLIT_DRIFT")
    return {"status": "PRICE77_CHAIN_ORIGINAL_64_FORMAL_POST_AND_LIVE_AXIS_VERIFIED",
            "official_terminal": ref, "actual_post_wait": final["post_wait"], "formal_release": final["formal_same_inode_release"],
            "first_pass_formal_event": final["formal_event"], "all_original_audit_terminal": annex["terminal"],
            "independent_body_and_ledger_scopes": len(checks), "current_axis": {"buckets": len(axis["accepted_buckets"]),
              "keys": axis["accepted_keys"], "natives": axis["accepted_natives"]},
            "independent_read_only": True, "formal_credit_by_this_observer": 0}, 0


def cli():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="mode", required=True)
    actions.add_parser("preview")
    closed = actions.add_parser("closed")
    closed.add_argument("batch", choices=WAVE)
    handoff = actions.add_parser("handoff")
    handoff.add_argument("prior", choices=WAVE[:-1])
    handoff.add_argument("following", choices=WAVE[1:])
    actions.add_parser("formal")
    args = parser.parse_args()
    guard_project()
    if args.mode == "preview":
        return preview(), 0
    if args.mode == "closed":
        return new_closure(args.batch)
    if args.mode == "handoff":
        return observe_successor(args.prior, args.following)
    return formal()


if __name__ == "__main__":
    try:
        result, code = cli()
    except (ValueError, RuntimeError, KeyError, OSError) as error:
        result, code = {"status": "PRICE77_CHAIN_INDEPENDENT_REFUSAL", "reason": str(error), "formal_credit": 0}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)

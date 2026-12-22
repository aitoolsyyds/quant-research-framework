"""Recheck A-body audits and read ledgers from actual B, parent and follower terminals."""
import argparse
import json
from pathlib import Path

from guard import BATCHES, DATE, NINE, SEALED, frozen, guard_project, live, native, need, raw_pin, read

RETRY = NINE.parent / "recursive77_fresh_retry_candidate/fresh-002"
FOLLOW = NINE / "moderator_follow_batches"
FOLLOW_SCHEMA = "ALL_FIVE_ORIGINAL_PRICE77_BATCHES_A_B_AND_RELEASES_VERIFIED"


def exact_ref(ref, expected):
    need(isinstance(ref, dict) and ref.get("path") == str(expected),
         "PRICE77_BODY_ANNEX_WRONG_ORIGINAL_SCOPE_PATH:" + str(expected))
    actual, raw = raw_pin(expected)
    need(actual == ref, "PRICE77_BODY_ANNEX_BOUND_DIGEST_DRIFT:" + str(expected))
    return raw


def exact_doc(ref, expected):
    return json.loads(exact_ref(ref, expected))


def exact_read_ledger(ref, expected, approved):
    rows = [json.loads(line) for line in exact_ref(ref, expected).splitlines()]
    fixed = [dict(bytes=r["bytes"], path=r["path"], sha256=r["sha256"], event=event)
             for r in approved for event in ("STARTED", "RETURNED")]
    need(rows == fixed, "PRICE77_BODY_ANNEX_PREPARED_READSET_OR_ORDER_DRIFT")
    return len(approved)


def rejected(call, prefix):
    try:
        call()
    except (ValueError, KeyError) as error:
        need(str(error).startswith(prefix), "INCORRECT_PRICE77_BODY_ANNEX_REFUSAL:" + str(error))
        return str(error)
    raise ValueError("PRICE77_BODY_ANNEX_ACCEPTED_DRIFT")


def retained():
    guard_project()
    formal_ref, formal = read(SEALED / "FINAL_READBACK.json")
    _, intent = read(SEALED / "INTENT.json")
    proof = intent["proof"]
    need(formal["status"] == "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK" and formal["formal_written"]
         and proof["recovery"] == "PRICE77_FRESH002_ORIGINAL_RETAINED_WINDOW", "PRICE77_BODY_ANNEX_OLD_FORMAL_SCOPE")
    board = RETRY / "controller_launch"
    parent_ref = proof["retry_parent_wait"]
    parent = exact_doc(parent_ref, board / "WAIT.json")
    parent_launch = exact_doc(parent["launch"], board / "LAUNCH.json")
    handoff_ref = proof["window_handoff"]
    handoff = exact_doc(handoff_ref, board / "WINDOW_HANDOFF.json")
    release_ref = proof["fresh_release"]
    release = exact_doc(release_ref, board / "SAME_INODE_RELEASE.json")
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and native.zero(parent["native_exit"])
         and parent["pid"] == parent_launch["pid"] and parent["window_handoff"] == handoff_ref
         and [item["bucket"] for item in release["accepted"]] == [28, 31]
         and [row["bucket"] for row in handoff["rows"]] == [28, 31], "PRICE77_BODY_ANNEX_ACTUAL_RETAINED_PARENT")
    native.check_release(release, {"same_inode": proof["lock"], "parent_wait": parent_ref,
                                  "accepted": release["accepted"]}, parent, parent_launch["at"])
    _, specification, _, _ = frozen()
    by_number = {r["bucket"]: r for r in specification["buckets"]}
    rows, original = [], {}
    for accepted, windows in zip(release["accepted"], handoff["rows"], strict=True):
        bucket = accepted["bucket"]
        own = board / f"bucket_{bucket:02d}"
        wait = exact_doc(accepted["wait"], own / "WAIT.json")
        child = exact_doc(wait["launch"], own / "LAUNCH.json")
        review = exact_doc(accepted["independent"], own / "INDEPENDENT_REVIEW.json")
        binding = review["result"]["binding"]
        need(wait["source"] == "OWN_SUBPROCESS_WAIT" and native.zero(wait["native_exit"])
             and wait["pid"] == child["pid"] and child["parent_pid"] == parent["pid"]
             and review["source"] == "ACTUAL_INDEPENDENT_CHILD_WAIT" and native.zero(review["actual_exit"])
             and review["native_wait"] == binding["A_child_wait"] == accepted["wait"]
             and binding["A_parent_wait"] == parent_ref and binding["window_handoff"] == handoff_ref
             and binding["same_inode"] == proof["lock"], "PRICE77_BODY_ANNEX_ACTUAL_OLD_A_B_AND_OWNER")
        audit_ref = binding["A_body_open_audit"]
        d = exact_doc(audit_ref, own / "BODY_OPEN_AUDIT.json")
        need(audit_ref["path"] == str(own / "BODY_OPEN_AUDIT.json") and d["bucket"] == bucket
             and d["window_handoff"] == handoff_ref and d["D74_body_opens"] == d["raw_vendor_body_opens"] == 0
             and d["cached_window_open_count"] == d["copied_oracle_open_count"] == 1 and native.zero(d["expected_exit"]),
             "PRICE77_BODY_ANNEX_RETAINED_WINDOW_NOT_FIRST_PASS")
        ledger, = (f for f in windows["files"] if f["name"] == "read_ledger.jsonl")
        expected_old = NINE.parent / "recursive77_fresh_eleven_candidate/fresh-001/buckets" / f"bucket_{bucket:02d}/run1/read_ledger.jsonl"
        expected_new = RETRY / "buckets" / f"bucket_{bucket:02d}/run1/read_ledger.jsonl"
        need(windows["old_owner"] == str(expected_old.parents[1]) and windows["new_owner"] == str(expected_new.parents[1])
             and binding["failed_window_input"]["files"]["read_ledger.jsonl"] == ledger["old"]
             and ledger["old"]["sha256"] == ledger["new"]["sha256"]
             and ledger["old"]["bytes"] == ledger["new"]["bytes"], "PRICE77_BODY_ANNEX_OLD_NEW_LEDGER_OWNERSHIP")
        inputs = [e["frozen_body_reference"] for e in by_number[bucket]["d74"]["prepared_parts"]]
        count = exact_read_ledger(ledger["old"], expected_old, inputs)
        need(exact_read_ledger(ledger["new"], expected_new, inputs) == count, "PRICE77_BODY_ANNEX_RETAINED_LEDGER_DRIFT")
        finite, nonfinite = native.bounded_samples(review["result"], by_number[bucket])
        rows.append({"bucket": bucket, "a_wait": accepted["wait"], "b_review": accepted["independent"],
                     "body_audit": audit_ref, "old_original_read_ledger": ledger["old"], "copied_original_read_ledger": ledger["new"],
                     "historical_prepared_pairs": count, "recovery_d74_opens": 0, "keys": accepted["keys"],
                     "finite": finite, "nonfinite": nonfinite})
        original[bucket] = (own, audit_ref, expected_new, ledger["new"], inputs)
    own28, a28, led28, l28, parts28 = original[28]
    _, a31, _, l31, _ = original[31]
    refusal = {
        "other_bucket_audit": rejected(lambda: exact_doc(a31, own28 / "BODY_OPEN_AUDIT.json"),
                                       "PRICE77_BODY_ANNEX_WRONG_ORIGINAL_SCOPE_PATH"),
        "other_bucket_ledger": rejected(lambda: exact_read_ledger(l31, led28, parts28),
                                        "PRICE77_BODY_ANNEX_WRONG_ORIGINAL_SCOPE_PATH"),
        "same_path_bad_pin": rejected(lambda: exact_doc(a28 | {"sha256": "0" * 64}, own28 / "BODY_OPEN_AUDIT.json"),
                                      "PRICE77_BODY_ANNEX_BOUND_DIGEST_DRIFT"),
        "same_read_ledger_incomplete_approved_sequence": rejected(lambda: exact_read_ledger(l28, led28, parts28[:-1]),
                                                                 "PRICE77_BODY_ANNEX_PREPARED_READSET_OR_ORDER_DRIFT"),
    }
    return {"status": "REAL_FORMAL_55_RETAINED_WINDOW_A_AND_B_AUDIT_LEDGER_READBACK", "fixed_endpoint": specification["endpoint"]["observation"],
            "old_formal": formal_ref, "actual_parent": parent_ref, "released_inode": release_ref, "handoff": handoff_ref,
            "rows": rows, "refusals": refusal, "prepared_market_bodies_read": 0, "formal_credit": 0}


def first_pass(batch):
    # Successful current data will be read only after actual A/B/parent and follower seals. Until then, it is pending.
    observation = live(batch)
    w = observation["parent_wait"]
    if w is None:
        raise RuntimeError("PRICE77_BODY_ANNEX_WAIT_FOR_ACTUAL_PARENT:" + batch)
    need(native.zero(w["native_exit"]), "PRICE77_BODY_ANNEX_ACTUAL_PARENT_FAILED_PRESERVE")
    if observation["release"] is None:
        raise RuntimeError("PRICE77_BODY_ANNEX_WAIT_FOR_ACTUAL_RELEASE:" + batch)
    review_path = FOLLOW / batch / "FINAL_READBACK.json"
    if not review_path.is_file():
        raise RuntimeError("PRICE77_BODY_ANNEX_WAIT_FOR_ORIGINAL_FOLLOWER_SEAL:" + batch)
    follower_ref, follower = read(review_path)
    need(follower["batch"] == batch and follower["same_inode_release"] == observation["release"]
         and exact_doc(follower["actual_parent_wait"], native.managed.runtime(batch).BOARD / "WAIT.json") == w,
         "PRICE77_BODY_ANNEX_WRONG_ACTUAL_FOLLOWER_OWNER")
    _, freeze, _, _ = frozen()
    wanted = {r["bucket"]: r for r in freeze["buckets"]}
    rows = []
    for seen, approved in zip(observation["rows"], follower["buckets"], strict=True):
        proof = seen["closed_metadata"]
        k = seen["bucket"]
        need(k == approved["bucket"] and proof["body_audit"] == approved["body_open_audit"]
             and proof["a_wait"] == approved["original_A_wait"] and proof["b_review"] == approved["original_B_review"]
             and native.zero(proof["a_exit"]) and native.zero(proof["b_exit"]),
             "PRICE77_BODY_ANNEX_FOLLOWER_RECORDED_A_AUDIT_OR_B_DRIFT")
        bdir = native.managed.runtime(batch).BUCKETS / f"bucket_{k:02d}"
        body_path = bdir / "run1/read_ledger.jsonl"
        commit = exact_doc(proof["commit"], bdir / "bucket_commit.json")
        ledger = seen["read_ledger"]
        need(commit["members"]["read_ledger.jsonl"] == {field: ledger[field] for field in ("bytes", "sha256")},
             "PRICE77_BODY_ANNEX_LEDGER_NOT_IN_COMMITTED_OUTPUT")
        parts = [e["frozen_body_reference"] for e in wanted[k]["d74"]["prepared_parts"]]
        count = exact_read_ledger(ledger, body_path, parts)
        need(count == approved["prepared_body_reads"], "PRICE77_BODY_ANNEX_READ_COUNT_DRIFT")
        rows.append({"bucket": k, "a_wait": proof["a_wait"], "b_review": proof["b_review"], "body_audit": proof["body_audit"],
                     "read_ledger": ledger, "commit": proof["commit"], "prepared_pairs": count, "keys": seen["expected_keys"],
                     "finite": proof["finite"], "nonfinite": proof["nonfinite"]})
    return {"status": "CURRENT_FIRST_PASS_A_B_PARENT_FOLLOWER_BODY_AND_LEDGER_METADATA_PASS", "batch": batch,
            "fixed_endpoint": DATE, "follower": follower_ref, "actual_release": observation["release"], "rows": rows,
            "producer_payload_bodies_read": 0, "formal_credit": 0}


def all_first_pass():
    path = FOLLOW / "FOLLOW_BATCHES_TERMINAL.json"
    if not path.is_file():
        raise RuntimeError("PRICE77_BODY_ANNEX_WAIT_FOR_ALL_FIVE_ORIGINAL_FOLLOWER_TERMINAL")
    ref, terminal = read(path)
    batches = [first_pass(batch) for batch in BATCHES]
    rows = [row for b in batches for row in b["rows"]]
    need(terminal["status"] == FOLLOW_SCHEMA and [b["batch"] for b in batches] == [b["batch"] for b in terminal["batches"]]
         and [b["follower"] for b in batches] == [b["readback"] for b in terminal["batches"]]
         and (sum(r["keys"] for r in rows), sum(r["prepared_pairs"] for r in rows),
              sum(r["finite"] + r["nonfinite"] for r in rows)) == (33170, 99, 620),
         "PRICE77_BODY_ANNEX_EXACT_NINE_CUSTODY")
    return {"status": "ALL_NINE_REAL_A_B_AND_FOLLOWER_BODY_AND_LEDGER_CUSTODY_READY_FOR_ORIGINAL_ADOPTION", "terminal": ref,
            "batches": batches, "fixed_endpoint": DATE, "full_history": False, "formal_credit": 0}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    s = cli.add_subparsers(dest="mode", required=True)
    s.add_parser("retained")
    b = s.add_parser("first-pass")
    b.add_argument("batch", choices=BATCHES)
    s.add_parser("before-adoption")
    a = cli.parse_args()
    try:
        outcome = retained() if a.mode == "retained" else first_pass(a.batch) if a.mode == "first-pass" else all_first_pass()
        print(json.dumps(outcome, ensure_ascii=False, indent=2))
    except (RuntimeError, ValueError, KeyError, OSError) as error:
        print(json.dumps({"status": "PRICE77_BODY_ANNEX_WAIT_OR_REFUSED", "reason": str(error), "formal_credit": 0},
                         ensure_ascii=False))
        raise SystemExit(75)

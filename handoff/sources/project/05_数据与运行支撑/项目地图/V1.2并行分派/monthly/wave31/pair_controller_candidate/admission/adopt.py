"""Prepare and, only on a later explicit coordinator grant, post the Wave31 pair together."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
PAIR_HOME = HERE.parent
WAVE = PAIR_HOME.parent
sys.path.insert(0, str(PAIR_HOME))
from handoff import (DAY, DAY_OWNER, ISSUER, MONTH, MONTH_OWNER, PREVIOUS, Pending, checked, cross_gate,
                     exact, load, lock_identity, need, no_shared_access, pin, read, timestamp)
from review import original_functions

PAIR = [DAY, MONTH]
ORDER = [MONTH, DAY]
KEYS = {DAY: 67032, MONTH: 23973}
SAMPLES = {DAY: 72, MONTH: 1464}
DAY_AXIS = "OTHER39_daily6_formal_axis_current"
MONTH_AXIS = "MONTH61_formal_axis_current"
EVENTS = ["MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"]
OUT = WAVE / "accepted_native_pair/FORMAL_POST.json"
JOURNAL_SOURCE = PREVIOUS / "pair_journal.py"
JOURNAL_SHA = "cf74ae3b394f92a2fdf04ff0e6f846074b944f4aac8d787a7619d2d1435edc11"
REVIEW_SHA = "7911be41d3a0ba50651a2f153a668a42b58d689f366f59cb4b73a8f1b754f358"
DECISION = "POST_WAVE31_ACTUAL_DAILY62_2023_AND_MONTH33_2017_TOGETHER"
PASS = "NATIVE_PAIR_FORMAL_READBACK_PASSED"


def journal_module():
    need(pin(JOURNAL_SOURCE)["sha256"] == JOURNAL_SHA, "FROZEN_ORIGINAL_WAVE30_PAIR_JOURNAL_DRIFT")
    return load("_wave31_original_pair_journal_transaction", JOURNAL_SOURCE)


def bytes_pins(raw, control):
    return {name: {"path": str(control / name), "bytes": len(data), "sha256": sha256(data).hexdigest()}
            for name, data in raw.items()}


def validate_records(month, day):
    need((month["scope"], day["task_id"]) == tuple(ORDER) and
         (month["formal_keys"], month["independent_samples"]) == (KEYS[MONTH], SAMPLES[MONTH]) and
         (day["keys"], day["samples"]) == (KEYS[DAY], SAMPLES[DAY]),
         "WAVE31_EXACT_PAIR_SCOPE_AND_COUNTS_REQUIRED")


def job_path(name):
    need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", name) is not None, "EXACT_WAVE31_JOB_NAME")
    path = PAIR_HOME / "controller_runs" / name
    need(path.resolve() == path, "WAVE31_JOB_MUST_BE_CANONICAL")
    return path


def same_physical(rebuilt, issued, field, accepted, filename):
    reviewed = issued[field]
    need(checked(reviewed) == accepted / filename, "ORIGINAL_WAVE31_REVIEW_OUTPUT_PATH " + field)
    need({k: v for k, v in reviewed.items() if k != "path"} ==
         {k: v for k, v in rebuilt[field].items() if k != "path"} and rebuilt | {field: reviewed} == issued,
         "ORIGINAL_WAVE31_REVIEW_PHYSICAL_REPLAY_DRIFT " + field)


def genuine(name):
    job = job_path(name)
    accepted = PAIR_HOME / "accepted_native_pair" / name
    paths = [job / f for f in ("WAIT.json", "RESULT.json", "SAME_INODE_RELEASE.json")]
    paths.extend(accepted / f for f in ("DAILY_CANDIDATE.json", "MONTH_CANDIDATE.json"))
    missing = [str(p.relative_to(PAIR_HOME)) for p in paths if not p.is_file()]
    if missing:
        raise Pending("WAITING_FOR_REAL_WAVE31_NATIVE_AND_REVIEW: " + ", ".join(missing))
    review_ref = pin(PAIR_HOME / "review.py")
    need(review_ref["sha256"] == REVIEW_SHA, "ORIGINAL_WAVE31_REVIEW_SOURCE_DRIFT")
    review = original_functions()
    pair, wait_ref, pair_ref, acquired = review["native_waits"](job, {"daily": DAY, "month": MONTH})
    wait = exact(wait_ref, job / "WAIT.json")
    receipt, = [p for p in paths if p.name == "SAME_INODE_RELEASE.json"]
    release_ref = pin(receipt)
    release = exact(release_ref, receipt)
    lease = {"path": acquired["lock"], "device": acquired["device"], "inode": acquired["inode"]}
    need(release["pair_result"] == pair_ref and release["parent_actual_wait"] == wait_ref and
         lock_identity(release) == lease and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and
         release["acquired"] is release["closed"] is True and
         timestamp(wait["at"]) <= timestamp(release["acquired_at"]) <= timestamp(release["closed_at"]),
         "WAVE31_ACTUAL_SAME_INODE_REACQUIRE_AND_CLOSE_REQUIRED")
    claim_ref = pin(PAIR_HOME / "PAIR_ISSUED.json")
    claim = exact(claim_ref, PAIR_HOME / "PAIR_ISSUED.json")
    slot = exact(claim["slot"], job / "JOINT_SLOT.json")
    request = exact(claim["request"], job / "REQUEST.json")
    execution = exact(wait["launch"], job / "LAUNCH.json")
    need(claim["request"] == slot["request"] and claim["pair"] == request["pair"] == slot["pair"] == PAIR and
         claim["actual_acquisition"] == pair["acquisition"] and slot["shared_lock"] == lease and
         execution["pid"] == request["pid"] == acquired["pid"] == slot["controller_pid"] == wait["pid"] and
         request["identity"] == slot["controller_identity"] and request["contract_sha256"] == slot["contract_sha256"] and
         slot["issuer_chat"] == ISSUER and
         slot["decision"] == "RUN_DAILY62_2023_AND_MONTH33_2017_AFTER_FISCAL116_AND_CROSS144_152",
         "WAVE31_COORDINATOR_SIGNED_ACTUAL_PAIR_CLAIM_REQUIRED")
    cross = cross_gate(lease, slot["fiscal_formal"])
    need(slot["cross26_handoff"] == claim["fiscal"]["cross26_handoff"] == cross and
         timestamp(cross["cross_closed_at"]) <= timestamp(slot["start_at"]) <= timestamp(acquired["at"]) <
         timestamp(slot["end_at"]), "WAVE31_CROSS14_RELEASE_OR_PARENT_SLOT_TIME_DRIFT")

    daily_ref, month_ref = [pin(accepted / f"{role}_CANDIDATE.json") for role in ("DAILY", "MONTH")]
    day, month = (read(checked(ref)) for ref in (daily_ref, month_ref))
    validate_records(month, day)
    with TemporaryDirectory(prefix="actual_physical_recheck_", dir=HERE) as directory:
        temporary = Path(directory)
        replay_day = review["verify_daily"](pair["business"]["daily"], DAY, DAY_OWNER, KEYS[DAY], SAMPLES[DAY],
                                            release_ref, job, temporary)
        replay_month = review["verify_month"](pair["business"]["month"], MONTH, MONTH_OWNER, KEYS[MONTH], SAMPLES[MONTH],
                                              release_ref, temporary)
        same_physical(replay_day, day, "product", accepted, "DAILY_PHYSICAL.json")
        same_physical(replay_month, month, "inventory", accepted, "MONTH_PHYSICAL.json")
    seal = read(PAIR_HOME / "PAIR_INPUTS.json")
    queue = read(checked(seal["queue_scan"]))
    native_daily = read(checked(pair["business"]["daily"]["result"]))
    formal = native_daily["formal_readback"]
    expected_formal = {
        "previous_event": queue["daily"]["previous_event"], "queue": queue["daily"]["original_queue"],
        "current_earliest": DAY, "axis": queue["daily"]["axis"], "formal_books": claim["fiscal"],
    }
    need(formal == expected_formal and all(
        formal["formal_books"][key] == queue["formal_three_books"][Path(formal["formal_books"][key]["path"]).name]
        for key in ("index", "progress", "events")), "NATIVE_FORMAL_BASELINE_DOES_NOT_MATCH_WAVE31_QUEUE")
    return {
        "job": name, "pair": pair_ref, "parent_wait": wait_ref, "same_inode_release": release_ref, "claim": claim_ref,
        "review": review_ref, "cross26": cross, "daily": daily_ref, "month": month_ref,
        "formal_three_books_before": queue["formal_three_books"],
        "previous_daily_event": queue["daily"]["previous_event"], "daily_queue": queue["daily"]["original_queue"],
        "projected_counts": {
            axis: [old["accepted_bucket_years"] + 1, old["accepted_keys"] + KEYS[scope]]
            for axis, old, scope in ((MONTH_AXIS, queue["monthly"]["axis"], MONTH), (DAY_AXIS, queue["daily"]["axis"], DAY))
        },
    }


def scope_events(raw, ledger):
    entries = [json.loads(line) for line in raw[ledger.EVENTS].splitlines()]
    matches = [row for row in entries if row.get("task_id") in PAIR or set(row.get("slots") or ()).intersection(PAIR)]
    return entries, matches


def validate_events(events, records):
    need([(e["event"], e["slots"]) for e in events] == list(zip(EVENTS, ([MONTH], [DAY]), strict=True)) and
         [event["evidence"] for event in events] == records and
         all(event["effects"] is False for event in events) and events[1]["task_id"] == DAY and
         (events[1]["keys"], events[1]["samples"]) == (KEYS[DAY], SAMPLES[DAY]),
         "WAVE31_EXACT_TWO_ORDERED_ORIGINAL_EVENTS_REQUIRED")


def changes_and_readback(pair, month, day, control, work, records, evidence=None, *, before_replace=lambda _: None):
    ledger = month.L
    validate_records(records[0], pair.original.checked(records[1]))
    apply = pair.transaction(month, day, records[1])
    active = work / "active.json"
    if evidence is not None and active.is_file():
        pending = read(active)
        need(pending["before"] == {key: value["sha256"] for key, value in evidence["formal_three_books_before"].items()},
             "WAVE31_PENDING_JOURNAL_DOES_NOT_MATCH_APPROVED_BASELINE")
    recovered = pair.recover_owned(month, control, work, records)
    start = month.shared.snapshot(control)
    entries, existing = scope_events(start["raw"], ledger)
    if existing:
        validate_events(existing, records)
    elif evidence is not None:
        rows = [e for e in entries if e.get("event") == pair.original.DAY_EVENT]
        booked = {e["task_id"] for e in rows}
        sequence = read(checked(evidence["daily_queue"]))["tasks"]
        need(rows[-1] == evidence["previous_daily_event"] and len(rows) == len(booked) and
             next(t for t in sequence if t not in booked) == DAY and
             bytes_pins(start["raw"], control) == evidence["formal_three_books_before"],
             "WAVE31_SIGNED_FROZEN_QUEUE_OR_THREE_BOOKS_CHANGED")
    added = apply(control, work, start, records, before_replace=before_replace)
    end = month.shared.snapshot(control)
    need(added in ([], ORDER) and recovered in ([], ORDER) and not (added and recovered), "PAIR_MUST_POST_ATOMICALLY_ONCE")
    settled, matching = scope_events(end["raw"], ledger)
    validate_events(matching, records)
    first = settled.index(matching[0])
    need(settled[first:first + 2] == matching, "WAVE31_FORMAL_PAIR_EVENTS_MUST_BE_CONTIGUOUS")
    need(apply(control, work, end, records) == [] and month.shared.snapshot(control) == end,
         "WAVE31_SAME_EVIDENCE_REPLAY_CHANGED")
    initial, final = (json.loads(snapshot["raw"][ledger.PROGRESS]) for snapshot in (start, end))
    preserve = lambda axes: {name: value for name, value in axes.items() if name not in (MONTH_AXIS, DAY_AXIS)}
    need(preserve(initial) == preserve(final) and start["raw"][ledger.INDEX] == end["raw"][ledger.INDEX] and
         end["raw"][ledger.EVENTS].startswith(start["raw"][ledger.EVENTS]), "OTHER_AXES_INDEX_OR_EVENT_PREFIX_CHANGED")
    counts = pair.original.totals(end, ledger, MONTH_AXIS, DAY_AXIS)
    if evidence is not None:
        closed = timestamp(read(checked(evidence["same_inode_release"]))["closed_at"])
        need(all(closed <= timestamp(e["at"]) for e in matching), "WAVE31_EVENTS_PRECEDE_PAIR_RELEASE")
        if added or recovered:
            need(counts == evidence["projected_counts"], "WAVE31_POST_COUNTS_DRIFT")
    return {"added": added, "recovered": recovered, "events": matching, "counts": counts, "repeat_added": 0}


def template(evidence):
    return {"issuer_chat": ISSUER, "decision": DECISION, "pair": PAIR, "books": evidence["formal_three_books_before"],
            "admission_source": pin(Path(__file__).resolve()), "formal_output": str(OUT), "evidence": evidence}


def post_for_coordinator(name, grant, digest):
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ORIGINAL_COORDINATOR_REQUIRED")
    need(grant.is_absolute() and grant.resolve() == grant and grant.is_relative_to(HERE) and
         grant.suffix == ".json" and pin(grant)["sha256"] == digest, "EXACT_COORDINATOR_GRANT_PIN_REQUIRED")
    need(OUT.resolve() == OUT, "EXACT_WAVE31_CANONICAL_FORMAL_OUTPUT")
    evidence = genuine(name)
    need(read(grant) == template(evidence), "COORDINATOR_GRANT_DOES_NOT_MATCH_ACTUAL_EVIDENCE")
    pair = journal_module()
    month, day = pair.writers()
    ledger = month.L
    control, work = month.shared.CTL, month.shared.WORK
    records = [read(checked(evidence["month"])), evidence["daily"]]
    release = read(checked(evidence["same_inode_release"]))
    need(timestamp(release["closed_at"]) <= timestamp(ledger.now()), "COORDINATOR_CANNOT_POST_BEFORE_PAIR_RELEASE")
    if OUT.exists():
        existing = read(OUT)
        _, logged = scope_events(month.shared.snapshot(control)["raw"], ledger)
        validate_events(logged, records)
        need(existing["status"] == PASS and existing["pair"] == evidence["pair"] and existing["events"] == logged and
             existing["parent_actual_wait"] == evidence["parent_wait"] and
             existing["same_inode_release"] == evidence["same_inode_release"] and
             existing["counts"] == evidence["projected_counts"] and existing["repeat_added"] == 0,
             "WAVE31_EXISTING_FORMAL_RECEIPT_DRIFT")
        return {"status": PASS, "formal_post": pin(OUT), "repeat_added": 0, "invocation_added": []}
    with ledger.writer(work):
        result = changes_and_readback(pair, month, day, control, work, records, evidence)
        need(result["counts"] == evidence["projected_counts"], "WAVE31_EXACT_POST_READBACK_COUNTS")
        output = {
            "status": PASS, "events": result["events"], "pair": evidence["pair"], "counts": result["counts"],
            "repeat_added": 0, "parent_actual_wait": evidence["parent_wait"],
            "same_inode_release": evidence["same_inode_release"], "cross26_handoff": evidence["cross26"],
            "daily_candidate": evidence["daily"], "month_candidate": evidence["month"], "formal_write": True,
        }
        OUT.parent.mkdir(exist_ok=True)
        output_ref = pair.original.save(OUT, output)
    return {"status": PASS, "formal_post": output_ref, "repeat_added": 0,
            "invocation_added": result["added"], "recovered": result["recovered"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("plan", "post-for-coordinator"))
    parser.add_argument("--job", required=True)
    parser.add_argument("--grant", type=Path)
    parser.add_argument("--grant-sha256")
    args = parser.parse_args()
    try:
        if args.mode == "plan":
            no_shared_access()
            result = template(genuine(args.job))
        else:
            need(args.grant and args.grant_sha256, "EXACT_COORDINATOR_GRANT_REQUIRED")
            result = post_for_coordinator(args.job, args.grant, args.grant_sha256)
        print(json.dumps(result, ensure_ascii=False))
    except Pending as error:
        print(json.dumps({"status": "PENDING_NO_FORMAL_WRITE", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, AssertionError) as error:
        print(json.dumps({"status": "REFUSED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)

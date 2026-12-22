"""Read just the real terminal evidence before the next fixed-endpoint batches."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys

from inventory import BATCHES, EXISTING, FACTOR, FRESH, HERE, LANES, PROJECT, PROGRESS, TECH, need, raw_pin, read

PRICE = EXISTING / "formal_after_fresh"
TECH198 = TECH / "history_throughput_reuse/198060_cold_resume_candidate"
CROSS_TAIL = LANES / "cross26/remaining_2016_00_four_segments_candidate/managed_tail_candidate"
CROSS_WHOLE = LANES / "cross26/whole_2016_00_adoption_candidate"
FISCAL = LANES / "fiscal/wave25_next_frozen_candidate"
DECLARED = HERE / "CONTROLLER_PRIORITY_PROOFS.json"
FIRST = FRESH / "fresh-001/controller_launch"
RETRY = TECH / "recursive77_fresh_retry_candidate/fresh-002/controller_launch"
OWNER = "REF_REDACTED"


class Pending(ValueError):
    pass


def required(path, message):
    if not path.is_file():
        raise Pending(message)
    return read(path)


def checked(ref, path):
    return read(path, ref)[1]


def clock(at):
    moment = datetime.fromisoformat(at)
    need(moment.utcoffset() is not None, "PRICE77_PRIORITY_MISSING_TIMEZONE")
    return moment


def ordered(*times):
    stamps = list(map(clock, times))
    need(stamps == sorted(stamps), "PRICE77_PRIORITY_CHAIN_CLOCK_DRIFT")


def zero(v):
    return type(v) is int and v == 0


def lock_shape(object):
    return {key: object[key] for key in ("path", "device", "inode")}


def actual_wait(ref, path):
    body = checked(ref, path)
    need(body["source"] == "ACTUAL_PARENT_WAIT" and zero(body.get("native_exit", body.get("exit"))),
         "PRICE77_PRIORITY_PRESERVE_FAILED_ACTUAL_WAIT:" + path.name)
    return body


def price55(lock):
    final_ref, final = required(PRICE / "FINAL_READBACK.json", "WAIT_FOR_ACTUAL_FORMAL_PRICE77_55")
    intent_ref, intent = required(PRICE / "INTENT.json", "WAIT_FOR_PRICE77_FORMAL_INTENT")
    need(final["status"] == "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK" and final["formal_written"] is True
         and (final["accepted_buckets"], final["accepted_keys"]) == (55, 243960) and final["books"] == intent["after"]
         and final["transactions"] == ["price77.20201231.verified-existing-six", "price77.20201231.resumed-05-06-and-first-28-31"],
         "PRICE77_WRONG_FORMAL_55_READBACK")
    proof = intent["proof"]
    release_ref = proof["fresh_release"]
    release_path = Path(release_ref["path"])
    first = release_path.parent
    need(release_path.name == "SAME_INODE_RELEASE.json" and first in {FIRST, RETRY},
         "PRICE77_55_ORIGINAL_FRESH_OR_EXACT_RETRY_ROOT_REQUIRED")
    release = checked(release_ref, release_path)
    wait = actual_wait(release["native_parent_wait"], first / "WAIT.json")
    if first == RETRY:
        failed = checked(proof["failed_fresh"], FIRST / "WAIT.json")
        handoff = proof["window_handoff"]
        handoff_path = Path(handoff["path"])
        need(proof["recovery"] == "PRICE77_FRESH002_ORIGINAL_RETAINED_WINDOW"
             and failed["source"] == "ACTUAL_PARENT_WAIT" and failed["native_exit"] == 2
             and proof["retry_parent_wait"] == release["native_parent_wait"]
             and handoff_path.is_relative_to(RETRY.parents[1]) and read(handoff_path, handoff)[0] == handoff,
             "PRICE77_55_FRESH_RETRY_MISSING_ORIGINAL_FAILURE_OR_RETAINED_WINDOW_BINDING")
        ordered(failed["at"], wait["at"])
    need(release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["acquired"] is release["closed"] is True
         and lock_shape(release) == lock and [r["bucket"] for r in release["accepted"]] == [28, 31],
         "PRICE77_55_MISSING_SAME_INODE_RELEASE")
    for row in release["accepted"]:
        target = first / f'bucket_{row["bucket"]:02}'
        phase = checked(row["wait"], target / "WAIT.json")
        report = checked(row["independent"], target / "INDEPENDENT_REVIEW.json")
        need(phase["source"] == "OWN_SUBPROCESS_WAIT" and zero(phase["native_exit"]) and zero(report["actual_exit"])
             and report["native_wait"] == row["wait"] and report["result"]["keys"] == row["keys"],
             "PRICE77_55_FIRST_READ_BOTH_ORIGINAL_CHECKS_REQUIRED")
    ordered(wait["at"], release["acquired_at"], release["closed_at"], final["at"])
    events = [row for line in (PROGRESS.parent / "验收记录.jsonl").read_bytes().splitlines()
              if (row := json.loads(line)).get("task_id") in final["transactions"]
              and row.get("event") == "PRICE77_FIXED_ENDPOINT_LIMITED_BATCH_ACCEPTED_V1"]
    need([row["task_id"] for row in events] == final["transactions"]
         and [row["accepted_keys"] for row in events] == [228338, 243960]
         and all(row["fixed_endpoint_only"] is True for row in events), "PRICE77_FORMAL_55_UNIQUE_BOOK_EVENTS_REQUIRED")
    _, progress = read(PROGRESS)
    axis = next(v for k,v in progress.items() if k.startswith("PRICE77") and isinstance(v,dict) and "accepted_buckets" in v)
    need(len(set(axis["accepted_buckets"])) == len(axis["accepted_buckets"]) == 55
         and axis["accepted_keys"] == 243960 and axis["planned_keys"] == 277130
         and set(axis["accepted_buckets"]).isdisjoint({b for group in BATCHES.values() for b in group}),
         "PRICE77_CURRENT_DOMAIN_AXIS_MUST_STILL_BE_FORMAL_55")
    return {"final": final_ref, "intent": intent_ref, "release": release_ref, "at": final["at"], "closed_at": release["closed_at"]}


def technical(price, lock):
    board = TECH198 / "moderator_follow"
    ref, final = required(board / "READBACK.json", "WAIT_FOR_ACTUAL_198060_A_A_A_B_READBACK")
    wait = actual_wait(final["parent_wait"], board / "WAIT.json")
    receipt = checked(final["receipt"], TECH198 / "attempt-001/RESULT.json")
    need(final["status"] == "198060_ACTUAL_COLD_CONTINUATION_INDEPENDENT_READBACK"
         and (final["frozen_keys"], final["previous_keys_retained"], final["new_keys"]) == (79632, 46768, 32864)
         and zero(final["fixed_numeric_samples"]) and zero(final["formal_credit"])
         and final["predecessor"]["final"] == price["final"] and final["predecessor"]["physical_release"] == price["release"]
         and final["predecessor"]["lock"] == receipt["shared_lock"] == lock
         and receipt["status"] == "RECOVERED_198060_RETAINED_37_AND_ORIGINAL_B_PASSED" and receipt["descriptor_closed"] is True,
         "PRICE77_198060_ACTUAL_PREDECESSOR_DRIFT")
    for name, mode, row in zip(("A-001","A-002","A-003","B-001"),("compute","compute","compute","check"),receipt["native_phases"],strict=True):
        exits = checked(row["wait"], TECH198 / f"attempt-001/native/{name}/{mode}.exit.json")
        need(row["phase"] == name and row["mode"] == mode and exits["source"] == "OWN_SUBPROCESS_WAIT"
             and zero(exits["native_exit"]) and exits["reason"] is None, "PRICE77_198060_ORIGINAL_PHASE_NOT_PASSED")
    ordered(price["at"], wait["at"], final["at"])
    return {"final": ref, "receipt": final["receipt"], "wait": final["parent_wait"], "at": final["at"]}


def cross_tail(tech, lock):
    ref, final = required(CROSS_TAIL / "moderator_follow/FINAL_READBACK.json", "WAIT_FOR_ACTUAL_CROSS26_TAIL_A_B_AND_RELEASE")
    attempt = CROSS_TAIL / "attempt-001"
    wait = actual_wait(final["parent_wait"], attempt / "WAIT.json")
    release = checked(final["same_inode_release"], attempt / "SAME_INODE_RELEASE.json")
    raw_pin(attempt / "TAIL_COMPLETIONS.json", final["tail_completions"]["sha256"])
    need(release["parent_wait"] == final["parent_wait"] and final["closed"] is True
         and release["acquired"] is release["closed"] is True and lock_shape(release) == lock
         and release["tail_completions"] == final["tail_completions"], "PRICE77_CROSS26_TAIL_RELEASE_DRIFT")
    ordered(tech["at"], wait["at"], release["acquired_at"], release["closed_at"])
    return {"final": ref, "wait": final["parent_wait"], "release": final["same_inode_release"], "at": release["closed_at"]}


def final_ref(ref, within):
    path = Path(ref["path"])
    need(path.is_relative_to(within) and path.resolve() == path, "PRICE77_FUTURE_PRIORITY_REF_OUTSIDE_ORIGINAL_SCOPE")
    return read(path, ref)[1]


def formal_wait(ref, within, code_field):
    wait = final_ref(ref, within)
    launch = final_ref(wait["launch"], within)
    path = Path(ref["path"])
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait[code_field])
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["pid"] == launch["pid"]
         and launch["identity"][0] == wait["pid"]
         and all(Path(wait[field]["path"]).parent == path.parent for field in ("launch", "stdout", "stderr")),
         "PRICE77_FUTURE_FORMAL_REAL_PARENT_AND_CHILD_REQUIRED")
    for channel in ("stdout", "stderr"):
        output = wait[channel]
        need(raw_pin(Path(output["path"]), output["sha256"])[0] == output,
             "PRICE77_FUTURE_FORMAL_LOG_DRIFT")
    ordered(launch["at"], wait["at"])
    return wait


def released(value, lock):
    return (value["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and
            value["closed"] is value["acquired"] is True and lock_shape(value) == lock)


def future_formal(previous, lock):
    ref, declared = required(DECLARED, "WAIT_FOR_COORDINATOR_EXACT_CROSS26_WHOLE_AND_WAVE25_FORMAL_RECEIPT_PINS")
    need(declared["schema"] == "PRICE77_PRIORITY_ORIGINAL_FORMAL_RECEIPTS_V1"
         and declared["cross26_tail"] == previous["final"], "PRICE77_FUTURE_PRIORITY_CONFIG_DRIFT")
    cross, fiscal = declared["cross26_whole"], declared["fiscal126"]
    fc, ff = final_ref(cross["final"], CROSS_WHOLE), final_ref(fiscal["final"], FISCAL)
    need(fc["status"] == "PASS_2016_00_CROSS26_FORMAL_READBACK" and fc["scope"] == "cross26.00.2016"
         and ff["status"] == "WAVE25_FISCAL126_READBACK" and ff["scope"] == "fiscal162.202004.202005",
         "PRICE77_REQUIRES_EXACT_CROSS26_WHOLE_AND_WAVE25_FISCAL126")
    need(fc["formal_wait"] == cross["post_wait"] and ff["post_wait"] == fiscal["post_wait"]
         and ff["same_inode_release"] == fiscal["same_inode_release"], "PRICE77_FUTURE_FORMAL_OR_RELEASE_REF_DRIFT")
    cw = formal_wait(cross["post_wait"], CROSS_WHOLE, "native_exit")
    fw = formal_wait(fiscal["post_wait"], FISCAL, "exit")
    cr = final_ref(fc["same_inode_release"], CROSS_WHOLE)
    fr = final_ref(fiscal["same_inode_release"], FISCAL)
    need(released(cr, lock) and released(fr, lock), "PRICE77_FUTURE_FORMAL_SHARED_INODE_CLOSURES_REQUIRED")
    cross_native_wait = final_ref(cr["parent_wait"], CROSS_WHOLE)
    fiscal_native_wait = final_ref(ff["native_wait"], FISCAL)
    need(cross_native_wait["source"] == fiscal_native_wait["source"] == "ACTUAL_PARENT_WAIT"
         and zero(cross_native_wait["native_exit"]) and zero(fiscal_native_wait["native_exit"])
         and fr["native_parent_wait"] == ff["native_wait"],
         "PRICE77_FUTURE_FORMAL_NATIVE_PARENT_RELEASE_BINDING_DRIFT")
    receipt = final_ref(ff["formal_receipt"], FISCAL)
    need(receipt["official_months"] == 126 and receipt["official_keys"] == 48521592 and receipt["scope"] == "fiscal162.202004.202005"
         and (ff["formal_event"]["added_keys"], ff["formal_event"]["accepted_keys"],
              ff["formal_event"]["prespecified_numeric_cases"]) == (778896, 48521592, 5832)
         and ff["formal_event"]["periods"] == ["202004", "202005"],
         "PRICE77_WAVE25_EXACT_FORMAL126_REQUIRED")
    ordered(previous["at"], cross_native_wait["at"], cr["acquired_at"], cr["closed_at"], fc["formal_event"]["at"],
            cw["at"], fiscal_native_wait["at"], fr["acquired_at"], fr["closed_at"], ff["formal_event"]["at"], fw["at"], ff["at"])
    return {"declaration": ref, "cross26_whole": cross, "fiscal126": fiscal, "same_inode_release": fiscal["same_inode_release"],
            "closed_at": ff["at"], "same_inode": lock}


def overall(lock):
    price = price55(lock)
    native = technical(price, lock)
    tail = cross_tail(native, lock)
    floor = future_formal(tail, lock)
    return floor | {"price77_55": price, "technical_198060": native, "cross26_tail": tail}


def preceding_batch(batch, lock, floor):
    ordered_batches = list(BATCHES)
    number = ordered_batches.index(batch)
    if number == 0:
        return floor
    prior = ordered_batches[number - 1]
    board = HERE / "attempts" / prior / "controller_launch"
    rref, release = required(board / "SAME_INODE_RELEASE.json", "WAIT_FOR_PRIOR_NINE_BATCH_ACTUAL_RELEASE:" + prior)
    # This is the old verified final reader, never the release/acquire command.
    cli = subprocess.run([sys.executable, "-B", str(HERE / "managed.py"), prior, "terminal-readback"],
                         capture_output=True, text=True, cwd=PROJECT, check=False, timeout=30)
    need(cli.returncode == 0, "PRICE77_PREVIOUS_NINE_ORIGINAL_TERMINAL_REFUSED:" + cli.stderr.strip())
    result = json.loads(cli.stdout)
    wait = actual_wait(result["parent_wait"], board / "WAIT.json")
    need(result["status"] == "PASS_PRICE77_REMAINING_BATCH_ACTUAL_TERMINAL" and result["accepted"] == release["accepted"]
         and [item["bucket"] for item in result["accepted"]] == list(BATCHES[prior])
         and release["native_parent_wait"] == result["parent_wait"] and lock_shape(release) == result["same_inode"] == lock
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["acquired"] is release["closed"] is True,
         "PRICE77_PREVIOUS_NINE_ACTUAL_RELEASE_DRIFT")
    ordered(floor["closed_at"], wait["at"], release["acquired_at"], release["closed_at"])
    return floor | {"prior_nine_batch": result, "same_inode_release": rref, "closed_at": release["closed_at"]}

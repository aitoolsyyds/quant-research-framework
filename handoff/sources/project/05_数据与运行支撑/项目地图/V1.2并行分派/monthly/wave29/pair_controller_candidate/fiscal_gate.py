"""Verify Wave18 custody and the original three-file transaction by readback."""
from datetime import datetime
import json
from pathlib import Path

from contract import FBOARD, FHOME, FRUN, FISCAL, MONTH, DAY, PERIODS, checked, need, pin, read, read_pin

AB = ("compute", "check")
COUNTS = (768852, 5832)
TOTALS = (112, 43072236)
EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"


def timestamp(value):
    at = datetime.fromisoformat(value)
    need(at.utcoffset() is not None, "TIMESTAMP_REQUIRES_ZONE")
    return at


def exact(ref, path):
    need(ref["path"] == str(path), "WRONG_ORIGINAL_ARTIFACT " + path.name)
    return read_pin(ref)


def exited(code):
    return type(code) is int and code == 0


def validate_native(lock, launch_ref, launch, admission, wait, outputs, proof, release, identities, openers):
    """Check ordering, same inode, parent and A/B identities before receipt use."""
    pid = launch["pid"]
    need(wait["scope"] == launch["scope"] == proof["scope"] == FISCAL
         and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and launch["staged"] == admission["staged"]
         and launch["order"] == admission["predecessors"]["controller_order_receipt"]
         and admission["code"]["path"] == launch["argv"][3]
         and wait["source"] == "ACTUAL_PARENT_WAIT" and exited(wait["native_exit"])
         and wait["launch"] == launch_ref and wait["pid"] == pid == admission["pid"]
         and launch["identity"] == admission["parent_identity"], "FISCAL_ACTUAL_PARENT_WAIT")
    inode = (lock["device"], lock["inode"])
    need((admission["lock_device"], admission["lock_inode"]) == inode
         and proof["shared_lock"] == {k: release[k] for k in lock} == lock
         and proof["verification_published_under_shared_flock"] is True,
         "FISCAL_SAME_INODE_REQUIRED")
    need(proof["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
         and proof["staged"] == launch["staged"]
         and (proof["keys"], proof["prespecified_samples"]) == COUNTS
         and proof["prespecified_differences"] == 0, "FISCAL_AB_COMPLETE_REQUIRED")
    tracked = {pid}
    need(identities(pid) != tuple(launch["identity"]), "FISCAL_PARENT_STILL_LIVE")
    clocks = [launch["at"], admission["at"]]
    for phase in AB:
        started, child, ended = outputs[phase]
        native = proof["native"][phase]
        need(ended["source"] == "OWN_SUBPROCESS_WAIT" and exited(ended["exit_code"])
             and exited(native["exit_code"]) and ended["launched"] == native["launch"]
             and child["pid"] == ended["pid"] == started["pid"] == native["pid"]
             and child["ppid"] == native["ppid"] == pid
             and child["staged_sha256"] == launch["staged"]["sha256"]
             and started["argv"][3:6] == [admission["code"]["path"], "child", phase]
             and (child["inherited_lock_device"], child["inherited_lock_inode"]) == inode,
             "FISCAL_ORIGINAL_NATIVE_WAIT " + phase)
        clocks.extend([started["at"], ended["at"]])
        tracked.add(native["pid"])
        need(identities(native["pid"]) != (native["pgid"], native["start_identity"]), "FISCAL_CHILD_STILL_LIVE")
    need(len(tracked) == 3 and tracked.isdisjoint(openers)
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is True and release["closed"] is True, "FISCAL_RELEASE_REQUIRED")
    times = list(map(timestamp, clocks + [proof["at"], wait["at"], release["acquired_at"], release["closed_at"]]))
    need(times == sorted(times), "FISCAL_NATIVE_TIME_ORDER")


def validate_formal(receipt, terminal, submitted, matching, proof_ref, wait_ref, admission_ref, lock, wait_at):
    need(receipt["status"] == "PASS_FISCAL_201902_201903_OFFICIAL"
         and receipt["scope"] == receipt["task"] == terminal["scope"] == FISCAL
         and (receipt["keys_this_pair"], receipt["samples_this_pair"]) == COUNTS
         and (receipt["official_months"], receipt["official_keys"]) == TOTALS
         and receipt["repeat_added"] == 0
         and terminal["production_verification"] == proof_ref and terminal["parent_actual_wait"] == wait_ref
         and exited(terminal["parent_exit_code"])
         and terminal.get("actual_admission", admission_ref) == admission_ref
         and terminal["published_under_same_inode"] == lock, "FISCAL_FORMAL_READBACK_SCOPE")
    need(set(submitted.get("months", {})) == set(PERIODS) and submitted["task_id"] == FISCAL
         and (submitted["structure_keys"], submitted["prespecified_numeric_cases"]) == COUNTS
         and submitted["recovery"]["verification"] == proof_ref, "FISCAL_OFFICIAL_INDEX_SCOPE")
    need(len(matching) == 1, "FISCAL_EXACTLY_ONE_FORMAL_EVENT")
    event = matching[0]
    need(event["periods"] == PERIODS and event["accepted_keys"] == TOTALS[1]
         and (event["added_keys"], event["prespecified_numeric_cases"]) == COUNTS
         and event["standalone_recovery"]["verification"] == proof_ref
         and timestamp(wait_at) <= timestamp(event["at"]) <= timestamp(receipt["at"]),
         "FISCAL_FORMAL_EVENT_SCOPE_OR_TIME")


def validate(case, formal_ref, identities, openers):
    c, _, sources, _, _, _, _, queue = case
    lock = c["shared_lock"]
    launch_ref, admission_ref = sources["parent"], sources["admission"]
    launch = exact(launch_ref, FBOARD / "LAUNCH.json")
    admission = exact(admission_ref, FRUN / "admission.json")
    need(admission["staged"] == sources["staging"], "WAVE18_STAGE_CHANGED")
    stage = read_pin(sources["staging"])
    proof_ref, wait_ref, release_ref = [pin(path) for path in (
        FHOME / "VERIFICATION.json", FBOARD / "WAIT.json", FBOARD / "SAME_INODE_RELEASE.json"
    )]
    proof, wait, release = map(read_pin, (proof_ref, wait_ref, release_ref))
    need(release["native_parent_wait"] == wait_ref and release["production_verification"] == proof_ref
         and checked(wait["stdout"]) == FBOARD / "native.stdout"
         and checked(wait["stderr"]) == FBOARD / "native.stderr", "FISCAL_RELEASE_PIN_CHAIN")
    native = {phase: [exact(proof["native"][phase][k], FRUN / f"{phase}.{suffix}.json")
                      for k, suffix in (("launch", "launch"), ("identity", "identity"), ("wait", "exit"))]
              for phase in AB}
    need(proof["native"]["compute"]["launch"] == sources["compute"], "FISCAL_WRONG_COMPUTE_LAUNCH")
    validate_native(lock, launch_ref, launch, admission, wait, native, proof, release, identities, openers)

    root = FHOME.parent
    formal = Path(formal_ref["path"])
    need(formal == root / "adoption_candidate/FORMAL_ACCEPTANCE.json", "FISCAL_ORIGINAL_FORMAL_RECEIPT_REQUIRED")
    receipt = read_pin(formal_ref)
    review = exact(receipt["original_journal_review"], root / "adoption_candidate/INDEPENDENT_REVIEW.json")
    terminal_ref = receipt["actual_native_terminal"]
    terminal = exact(terminal_ref, root / "adoption_candidate/NATIVE_TERMINAL_READBACK.json")
    need(review["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE18_EVIDENCE"
         and review["scope"] == FISCAL and review["original_terminals"] == terminal_ref
         and terminal["native"] == proof["native"] and terminal["release"] == release_ref
         and terminal["original_launch"] == launch_ref, "FISCAL_FORMAL_WRONG_AB")
    index_path = Path(stage["baseline"]["fiscal_index"]["path"])
    index = exact(receipt["formal_index"], index_path)
    events_path = index_path.parent / "验收记录.jsonl"
    progress_path = index_path.parent / "阶段进度百分比_当前.json"
    raw_events = events_path.read_bytes()
    events = list(map(json.loads, raw_events.splitlines()))
    matching = [e for e in events if e.get("event") == EVENT and e.get("task_id") == FISCAL]
    validate_formal(receipt, terminal, index["pairs"].get(FISCAL, {}), matching, proof_ref, wait_ref,
                    admission_ref, lock, wait["at"])
    day_rows = [e for e in events if e.get("event") == queue["daily"]["previous_event"]["event"]]
    day_events = {e["task_id"]: e for e in day_rows}
    latest = [e for e in events if e.get("event") == queue["monthly"]["previous_event"]["event"]]
    need(len(day_rows) == len(day_events) and DAY not in day_events
         and day_rows[-1] == queue["daily"]["previous_event"]
         and latest[-1] == queue["monthly"]["previous_event"], "PAIR_QUEUE_ADVANCED")
    schedule = read_pin(queue["daily"]["original_queue"])["tasks"]
    need(next(task for task in schedule if task not in day_events) == DAY, "DAILY_QUEUE_CHANGED")
    events_ref, progress_ref = pin(events_path), pin(progress_path)
    import hashlib
    need(events_ref["sha256"] == hashlib.sha256(raw_events).hexdigest()
         and pin(index_path) == receipt["formal_index"], "FORMAL_READBACK_CHANGED")
    progress = read_pin(progress_ref)
    axis = progress["FISCAL162_formal_axis_current"]
    need((len(axis["accepted_periods"]), axis["accepted_keys"]) == TOTALS
         and set(PERIODS).issubset(axis["accepted_periods"]), "FISCAL_OFFICIAL_PROGRESS_TOTALS")
    stage_books = stage["baseline"]["fiscal_transaction_files"]
    frozen_progress = stage_books[progress_path.name]
    need(progress_ref != frozen_progress, "FISCAL_FORMAL_PROGRESS_NOT_UPDATED")
    need(pin(events_path) == events_ref and pin(progress_path) == progress_ref
         and pin(index_path) == receipt["formal_index"], "FORMAL_BOOKS_DRIFT_AFTER_READBACK")
    return {"formal": formal_ref, "proof": proof_ref, "wait": wait_ref, "release": release_ref,
            "events": events_ref, "progress": progress_ref, "index": receipt["formal_index"],
            "closed_at": release["closed_at"], "posted_at": receipt["at"], "fiscal_pid": launch["pid"]}

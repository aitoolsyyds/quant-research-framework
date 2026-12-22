"""Validate the Wave30 journal over private copies of the current actual three books."""

from copy import deepcopy
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

import adopt

HERE = Path(__file__).resolve().parent
TRIALS = ("before_events", "before_progress", "foreign_hash")


def guard(root):
    active = True

    def audit(event, args):
        if not active:
            return
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            if path.suffix == ".lock" or (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                adopt.need(path.is_relative_to(root), "REHEARSAL_FORBIDS_SHARED_WRITE_OR_LOCK")
        if event in ("os.mkdir", "os.rename", "os.remove", "os.rmdir", "os.symlink", "os.link"):
            paths = args[:2] if event in ("os.rename", "os.symlink", "os.link") else args[:1]
            adopt.need(all(Path(p).resolve().is_relative_to(root) for p in paths), "REHEARSAL_MUTATION_OUTSIDE_PRIVATE_COPY")
    sys.addaudithook(audit)

    def release():
        nonlocal active
        active = False

    return release


def work_paths(root, name):
    adopt.need(name in TRIALS and root.resolve() == root and root.parent == HERE and
               root.name.startswith("rehearsal_"), "EXACT_PRIVATE_REHEARSAL_COPY_REQUIRED")
    return root / name / "control", root / name / "journal"


def records(root):
    return [adopt.read(root / "MONTH_FIXTURE.json"), adopt.pin(root / "DAILY_FIXTURE.json")]


def interrupt(root, name):
    ctl, work = work_paths(root, name)
    adopt.need(os.getpgrp() == os.getpid(), "TEST_CHILD_MUST_OWN_ISOLATED_PROCESS_GROUP")
    guard(root)
    pair = adopt.journal_module()
    month, day = pair.writers()
    ledger = month.L
    mark_on = ledger.EVENTS if name == "before_events" else ledger.PROGRESS

    def stop(stage):
        if stage == mark_on:
            pair.original.save(root / name / "INTERRUPTION.json", {"pid": os.getpid(), "before_replace": stage})
            os.kill(os.getpid(), signal.SIGKILL)

    with ledger.writer(work):
        adopt.changes_and_readback(pair, month, day, ctl, work, records(root), before_replace=stop)
    raise AssertionError("PRIVATE_SIGKILL_DID_NOT_FIRE")


def rejected(operation, expected):
    try:
        operation()
    except (ValueError, AssertionError) as error:
        adopt.need(expected in str(error), "WRONG_REHEARSAL_REFUSAL " + str(error))
        return expected
    raise AssertionError("REFUSAL_EXPECTED " + expected)


def digests(snapshot):
    return {name: sha256(data).hexdigest() for name, data in snapshot["raw"].items()}


def trial(root, name, before, pair, month, day):
    control, work = work_paths(root, name)
    ledger = month.L
    control.mkdir(parents=True)
    for file, contents in before["raw"].items():
        ledger.durable(control / file, contents)
    cmd = [sys.executable, "-B", str(Path(__file__).resolve()), "interrupt", str(root), name]
    child = subprocess.Popen(cmd, start_new_session=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    _, error = child.communicate(timeout=40)
    adopt.need(child.returncode == -signal.SIGKILL, "EXPECTED_ACTUAL_SIGKILL " + error)
    interruption = adopt.read(root / name / "INTERRUPTION.json")
    pending = adopt.read(work / "active.json")
    stopped = month.shared.snapshot(control)
    expected_boundary = ledger.EVENTS if name == "before_events" else ledger.PROGRESS
    adopt.need(interruption == {"pid": child.pid, "before_replace": expected_boundary} and
               pending["tasks"] == adopt.ORDER and pending["ctl"] == str(control) and
               pending["before"] == digests(before) and stopped["raw"][ledger.INDEX] == before["raw"][ledger.INDEX] and
               stopped["raw"][ledger.PROGRESS] == before["raw"][ledger.PROGRESS] and
               digests(stopped)[ledger.EVENTS] == pending["before" if name == "before_events" else "after"][ledger.EVENTS],
               "JOURNAL_INTERRUPTED_AT_WRONG_ACTUAL_WRITE")
    rec = records(root)
    counts = pair.original.totals(before, ledger, month.shared.AXIS, day.S.AXIS)
    report = {"case": name, "actual_returncode": child.returncode, "pid": child.pid,
              "interruption": interruption, "journal_before": pending["before"], "journal_after": pending["after"],
              "observed_partial_hashes": digests(stopped)}
    with ledger.writer(work):
        if name == "foreign_hash":
            (control / ledger.PROGRESS).write_bytes(stopped["raw"][ledger.PROGRESS] + b" ")
            poisoned = month.shared.snapshot(control)
            report["foreign_hash_rejected"] = rejected(
                lambda: adopt.changes_and_readback(pair, month, day, control, work, rec),
                "OFFICIAL_EXPORT_RECOVERY_CONFLICT",
            )
            adopt.need(month.shared.snapshot(control) == poisoned and adopt.read(work / "active.json") == pending,
                       "THIRD_HASH_REFUSAL_CHANGED_PRIVATE_DESTINATION_OR_JOURNAL")
            return report
        recovered = adopt.changes_and_readback(pair, month, day, control, work, rec)
        settled = month.shared.snapshot(control)
        retry = adopt.changes_and_readback(pair, month, day, control, work, rec)
        adopt.need(recovered["recovered"] == adopt.ORDER and recovered["added"] == retry["added"] == retry["recovered"] == [] and
                   not (work / "active.json").exists() and digests(settled) == pending["after"] and
                   month.shared.snapshot(control) == settled, "PAIR_RECOVERY_OR_REPEAT_CHANGED")
        prior_progress = json.loads(before["raw"][ledger.PROGRESS])
        final_progress = json.loads(settled["raw"][ledger.PROGRESS])
        kept = {k: v for k, v in prior_progress.items() if k not in counts}
        adopt.need({k: v for k, v in final_progress.items() if k not in counts} == kept and
                   settled["raw"][ledger.INDEX] == before["raw"][ledger.INDEX] and
                   settled["raw"][ledger.EVENTS].startswith(before["raw"][ledger.EVENTS]),
                   "UNRELATED_AXIS_INDEX_OR_EVENT_PREFIX_CHANGED")
        expected = {month.shared.AXIS: [counts[month.shared.AXIS][0] + 1, counts[month.shared.AXIS][1] + adopt.KEYS[adopt.MONTH]],
                    day.S.AXIS: [counts[day.S.AXIS][0] + 1, counts[day.S.AXIS][1] + adopt.KEYS[adopt.DAY]]}
        adopt.need(recovered["counts"] == expected and retry["repeat_added"] == 0, "WRONG_PRIVATE_PROJECTED_COUNTS")
        report |= {"recovered": recovered["recovered"], "counts": recovered["counts"], "repeat_added": 0,
                   "event_slots": [e["slots"] for e in recovered["events"]], "nonpair_axes_index_preserved": True}
    return report


def rehearse():
    pair = adopt.journal_module()
    month, day = pair.writers()
    official = month.shared.CTL
    source = month.shared.snapshot(official)
    source_pins = adopt.bytes_pins(source["raw"], official)
    published, existing = adopt.scope_events(source["raw"], month.L)
    adopt.need(not existing, "CURRENT_WAVE31_ALREADY_EXISTS_USE_AN_ARCHIVED_BASELINE_FOR_DRILL")
    prior = adopt.read(adopt.PREVIOUS / "accepted_native_pair/FORMAL_POST.json")
    adopt.need(all(published.count(e) == 1 for e in prior["events"]), "ACTUAL_WAVE30_BASELINE_REQUIRED")
    pending = subprocess.run([sys.executable, "-B", str(HERE / "adopt.py"), "plan", "--job", "no-actual-wave31"],
                             capture_output=True, text=True, check=False, timeout=20)
    adopt.need(pending.returncode == 75 and json.loads(pending.stdout)["status"] == "PENDING_NO_FORMAL_WRITE",
               "MISSING_ACTUAL_REVIEW_DID_NOT_REFUSE")
    with TemporaryDirectory(dir=HERE, prefix="rehearsal_") as directory, ExitStack() as cleanup:
        root = Path(directory)
        cleanup.callback(guard(root))
        pair.original.save(root / "MONTH_FIXTURE.json", {
            "scope": adopt.MONTH, "formal_keys": adopt.KEYS[adopt.MONTH], "independent_samples": adopt.SAMPLES[adopt.MONTH],
            "acceptance": {"path": str(root / "MONTH_FIXTURE.json")}, "origin": "PRIVATE_COUNTS_ONLY",
        })
        pair.original.save(root / "DAILY_FIXTURE.json", {
            "task_id": adopt.DAY, "keys": adopt.KEYS[adopt.DAY], "samples": adopt.SAMPLES[adopt.DAY],
            "provenance_route": pair.original.DAY_ROUTE, "origin": "PRIVATE_COUNTS_ONLY",
        })
        month_record, day_ref = records(root)
        day_record = adopt.read(adopt.checked(day_ref))
        bad = deepcopy(month_record)
        bad["scope"] = "month61.31.2017"
        bad_day = deepcopy(day_record)
        bad_day["task_id"] = "other39-daily6.61.2023"
        rejects = [
            rejected(lambda: adopt.validate_records(bad, day_record), "WAVE31_EXACT_PAIR_SCOPE_AND_COUNTS_REQUIRED"),
            rejected(lambda: adopt.validate_records(month_record, bad_day), "WAVE31_EXACT_PAIR_SCOPE_AND_COUNTS_REQUIRED"),
        ]
        cases = [trial(root, name, source, pair, month, day) for name in TRIALS]
    adopt.need(month.shared.snapshot(official) == source and not adopt.OUT.exists(),
               "OFFICIAL_THREE_BOOKS_OR_FORMAL_EXIT_CHANGED")
    return {"status": "PASS_ACTUAL_PRIVATE_COPY_JOURNAL_RECOVERY", "trials": cases, "wrong_scope_refusals": rejects,
            "genuine_plan_before_native_exit": pending.returncode, "actual_source_book_pins": source_pins,
            "formal_writer_invoked": False, "production_lock_opened": False, "formal_write": False,
            "formal_output": str(adopt.OUT)}


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "interrupt":
        interrupt(Path(sys.argv[2]), sys.argv[3])
    else:
        assert sys.argv[1:] == []
        print(json.dumps(rehearse(), ensure_ascii=False, indent=2))

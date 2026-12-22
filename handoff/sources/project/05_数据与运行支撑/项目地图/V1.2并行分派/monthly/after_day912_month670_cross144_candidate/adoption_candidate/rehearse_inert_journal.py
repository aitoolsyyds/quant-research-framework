"""Exercise the unchanged journal on actual book copies using private sentinel changes."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import FunctionType

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import transaction as T
from baseline import PREVIOUS, PREVIOUS_SHA
from contract import need, pinned, read, read_pin
from custody import CONTROL
from rehearse_private import guard


TASKS = ["private_journal_control_alpha", "private_journal_control_beta"]
LABEL = "PRIVATE_SENTINELS_NO_SECURITIES_OR_SAMPLES"


def private_commit(ledger):
    def changes(control, snapshot, records):
        need(control.resolve().is_relative_to(HERE) and records == TASKS, "INERT_JOURNAL_PRIVATE_SCOPE")
        raw = snapshot["raw"]
        progress = json.loads(raw[ledger.PROGRESS])
        if LABEL in progress:
            need(progress[LABEL] == TASKS, "INERT_SENTINEL_PROGRESS_CONFLICT")
            return [], {}
        events = b"".join(json.dumps({"event": LABEL, "private_control": task}).encode() + b"\n"
                         for task in TASKS)
        return TASKS, raw | {ledger.EVENTS: raw[ledger.EVENTS] + events,
                             ledger.PROGRESS: ledger.wire(progress | {LABEL: TASKS})}

    original = ledger.commit
    call = FunctionType(original.__code__, original.__globals__ | {"changes": changes})
    call.__kwdefaults__ = original.__kwdefaults__
    return call


def interrupt(case, boundary):
    need(case.parent.parent == HERE and case.parent.name.startswith("inert-journal-"), "INERT_JOURNAL_WORKER_ROOT")
    guard(case)
    month, _ = T.journal_module().writers()
    ledger, control, work = month.L, case / "control", case / "journal"
    need(boundary in (ledger.EVENTS, ledger.PROGRESS), "INERT_JOURNAL_BOUNDARY")

    def kill_at(name):
        if name == boundary:
            (case / "INTERRUPTED_AT").write_text(name + "\n")
            os.kill(os.getpid(), signal.SIGKILL)

    with ledger.writer(work):
        private_commit(ledger)(control, work, month.shared.snapshot(control), TASKS, before_replace=kill_at)
    raise AssertionError("INERT_JOURNAL_REAL_INTERRUPT_NOT_REACHED")


def exercise():
    pair = T.journal_module()
    month, day = pair.writers()
    ledger = month.L
    source = month.shared.snapshot(CONTROL)
    raw = source["raw"]
    refs = T.bytes_pins(raw, CONTROL)
    formal = read_pin(pinned(PREVIOUS, PREVIOUS_SHA))
    need(refs == formal["formal_books"] and pair.original.totals(source, ledger, T.MONTH_AXIS, T.DAY_AXIS) == T.BEFORE,
         "INERT_TEST_REQUIRES_ACTUAL_144_912_670_BASELINE")
    outcomes = {}
    with TemporaryDirectory(prefix="inert-journal-", dir=HERE) as directory:
        root = Path(directory)
        guard(root)
        for label, boundary in (("normal", None), ("events_replace", ledger.EVENTS),
                                ("progress_replace", ledger.PROGRESS), ("foreign_digest", ledger.PROGRESS)):
            case = root / label
            control, work = case / "control", case / "journal"
            control.mkdir(parents=True)
            for name, data in raw.items():
                (control / name).write_bytes(data)
            ran = None
            if boundary is not None:
                run = subprocess.run([sys.executable, "-I", "-B", str(Path(__file__).resolve()),
                                      "interrupt", str(case), boundary], capture_output=True, timeout=40, check=False)
                need(run.returncode == -signal.SIGKILL and not run.stderr
                     and (case / "INTERRUPTED_AT").read_text().strip() == boundary, "INERT_JOURNAL_REAL_SIGKILL_MISSING")
                ran = run.returncode
                pending = read(work / "active.json")
                need(pending["tasks"] == TASKS and pending["before"] ==
                     {name: ref["sha256"] for name, ref in refs.items()}, "INERT_JOURNAL_BASELINE_CHANGED")
            with ledger.writer(work):
                if label == "foreign_digest":
                    progress = control / ledger.PROGRESS
                    progress.write_bytes(progress.read_bytes() + b" ")
                    torn = month.shared.snapshot(control)
                    try:
                        ledger.recover(control, work)
                    except ValueError as error:
                        need(str(error) == "OFFICIAL_EXPORT_RECOVERY_CONFLICT" and month.shared.snapshot(control) == torn
                             and read(work / "active.json") == pending, "INERT_JOURNAL_BAD_CONFLICT_OR_MUTATION")
                        outcomes[label] = {"child_exit": ran, "refused": str(error), "preserved": True}
                    else:
                        raise AssertionError("INERT_JOURNAL_FOREIGN_DIGEST_ACCEPTED")
                    continue
                invoke = private_commit(ledger)
                added = invoke(control, work, month.shared.snapshot(control), TASKS) if ran is None else []
                recovered = ledger.recover(control, work) if ran is not None else []
                settled = month.shared.snapshot(control)
                need(invoke(control, work, settled, TASKS) == [] and month.shared.snapshot(control) == settled
                     and not (work / "active.json").exists(), "INERT_JOURNAL_REPLAY_CHANGED")
            final = settled["raw"]
            need(final[ledger.INDEX] == raw[ledger.INDEX] and final[ledger.EVENTS].startswith(raw[ledger.EVENTS])
                 and [row["private_control"] for row in map(json.loads, final[ledger.EVENTS][len(raw[ledger.EVENTS]):].splitlines())] == TASKS
                 and json.loads(final[ledger.PROGRESS]) == json.loads(raw[ledger.PROGRESS]) | {LABEL: TASKS}
                 and (added, recovered) == ((TASKS, []) if ran is None else ([], TASKS)),
                 "INERT_JOURNAL_FINAL_STATE_CHANGED")
            outcomes[label] = {"child_exit": ran, "added": added, "recovered": recovered, "repeat_added": 0,
                               "fiscal_index_byte_identical": True}
    need(month.shared.snapshot(CONTROL) == source, "ACTUAL_THREE_BOOKS_MOVED_DURING_INERT_PROBE")
    return {"status": "ORIGINAL_JOURNAL_PRIVATE_SENTINEL_RECOVERY_PASSED", "control": LABEL,
            "actual_books_read_only": refs, "private_cases": outcomes, "physical_pair_receipts_used": False,
            "production_lock_opened": False, "formal_write": False, "official_books_unchanged": True}


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "EXACT_ISOLATED_INERT_JOURNAL")
    if sys.argv[1:2] == ["interrupt"]:
        interrupt(Path(sys.argv[2]).resolve(), sys.argv[3])
    else:
        print(json.dumps(exercise(), ensure_ascii=False, indent=2))

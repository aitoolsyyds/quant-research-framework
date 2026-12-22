"""Crash/recover original three-book PRICE77 writer with sealed real 55 in a private folder."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

from guard import HERE, SEALED, adopt, axis_readback, frozen, guard_project, native, need, raw_pin, read

TIMESTAMP = "2026-12-08T20:00:00+00:00"
PHASES = ("fault-before-progress", "recover", "repeat")


def case_proof(case):
    _, spec, _, _ = frozen()
    frozen_rows = {r["bucket"]: r for r in spec["buckets"]}
    rows = []
    for basin in adopt.PIECES:
        row = frozen_rows[basin]
        count = row["target_natives"]
        rows.append({"bucket": basin, "keys": row["keys"], "natives": count, "finite": count, "nonfinite": count,
                     "commit": {"path": str(case / f"UNPRODUCED_ILLUSTRATION_{basin:02d}_A")},
                     "independent": {"path": str(case / f"UNPRODUCED_ILLUSTRATION_{basin:02d}_B")}})
    return {"rows": rows, "future_nine_evidence_is_synthetic": True} | native.summarize(rows)


def step(case, phase):
    need(case.parent == HERE and case.resolve() == case and case.name.startswith("three-book-real55-private-")
         and phase in PHASES, "EXACT_PRIVATE_CASE_AND_PHASE")
    guard_project(private_writes=True)
    ledger = adopt.load_ledger()
    proof = case_proof(case)
    base = adopt.snapshot(ledger, case / "immutable-source")
    new, event = adopt.projected(ledger, base, proof, TIMESTAMP)

    def inject(name):
        if phase == PHASES[0] and name == adopt.PROGRESS:
            os._exit(81)

    # This is the running process's exclusively owned case; no shared lock is needed or opened.
    return adopt.transact(ledger, case / "control", case / "journal", base, new, event, before_replace=inject)


def main():
    guard_project(private_writes=True)
    ledger, archived, archived_meta = axis_readback(SEALED)
    ledger_live, active, active_meta = axis_readback(adopt.CONTROL)
    closure_ref, closure = read(SEALED / "FINAL_READBACK.json")
    need(closure["formal_written"] and closure["books"] == archived_meta["books"]
         and active_meta["old_formal_events"] == archived_meta["old_formal_events"],
         "ACTUAL_55_ARCHIVED_BOOKS_AND_UNIQUE_CURRENT_EVENTS_REQUIRED")
    case = Path(mkdtemp(prefix="three-book-real55-private-", dir=HERE)).resolve()
    for name in ("immutable-source", "control", "journal"):
        (case / name).mkdir()
    for name, wire in archived.items():
        ledger.durable(case / "immutable-source" / name, wire)
        ledger.durable(case / "control" / name, wire)
    proof = case_proof(case)
    target, event = adopt.projected(ledger, archived, proof, TIMESTAMP)
    projected_active, event_active = adopt.projected(ledger_live, active, proof, TIMESTAMP)
    need(event_active == event and projected_active[adopt.LATEST] == active[adopt.LATEST]
         and projected_active[adopt.CONTROL_EVENTS].startswith(active[adopt.CONTROL_EVENTS])
         and max(len(raw) for raw in projected_active.values()) <= 16 << 20, "CURRENT_PRIVATE_EVENT_PROJECTION_OR_LEDGER_CAP")
    live_before = json.loads(active[adopt.PROGRESS])
    live_after = json.loads(projected_active[adopt.PROGRESS])
    need(all(live_after[k] == v for k, v in live_before.items() if k not in (adopt.AXIS, "at")),
         "UNRELATED_PROGRESS_AXIS_CHANGED")
    runs = []
    for phase, exit_code in zip(PHASES, (81, 0, 0), strict=True):
        argv = [sys.executable, "-B", __file__, "step", str(case), phase]
        child = subprocess.run(argv, capture_output=True, text=True, timeout=45)
        need(child.returncode == exit_code and not child.stderr, "ORIGINAL_PRIVATE_PROCESS_EXIT:" + child.stderr)
        seen = adopt.snapshot(ledger, case / "control")
        journal_active = (case / "journal/active.json").exists()
        actual_events = adopt.selected_events(seen, [adopt.TASK])
        if phase == PHASES[0]:
            need(journal_active and seen[adopt.PROGRESS] == archived[adopt.PROGRESS]
                 and seen[adopt.CONTROL_EVENTS] == target[adopt.CONTROL_EVENTS] and actual_events == [event],
                 "EXPECTED_REAL_FAULT_AFTER_EVENT_BEFORE_PROGRESS")
        else:
            result = json.loads(child.stdout)
            need(not journal_active and seen == target and actual_events == [event] and result["repeat_added"] == 0
                 and result["recovered"] == (phase == PHASES[1]), "ORIGINAL_PRIVATE_RECOVERY_READBACK")
        runs.append({"phase": phase, "source": "OWN_SUBPROCESS_WAIT", "actual_exit": child.returncode,
                     "argv": argv, "journal_active": journal_active, "simulated_scope_events": len(actual_events),
                     "books": adopt.hashes(ledger, seen), "observed_at": datetime.now(timezone.utc).isoformat()})
    _, final_axis = adopt.axis_state(target, adopt.AFTER)
    _, _, active_end = axis_readback(adopt.CONTROL)
    return {"status": "ACTUAL_55_BOOKS_PRIVATE_ORIGINAL_INTERRUPTION_RECOVERY_AND_REPEAT_COMPATIBLE",
            "private_case": str(case), "first_real_55_reference": closure_ref, "actual_runs": runs,
            "future_9_payload": "Frozen keys/target membership with deliberately synthetic sample split and references",
            "verified_actual_historical_axis": {key: archived_meta[key] for key in ("buckets", "keys", "natives", "finite", "nonfinite")},
            "synthetic_axis_projection_only": {key: final_axis[key] for key in ("accepted_keys", "accepted_natives", "independent_numeric_cases",
                                                                                "independent_nonfinite_cases", "all_dates_complete",
                                                                                "all77_independent_arithmetic")},
            "current_live_projection_book_sizes": {name: len(wire) for name, wire in projected_active.items()},
            "existing_actual_current_book_hashes_initial": active_meta["books"], "existing_actual_current_book_hashes_final": active_end["books"],
            "shared_production_books_unchanged_across_observations": active_meta["books"] == active_end["books"],
            "producer_outputs_opened": 0, "production_lock_opened": False, "production_written": False, "formal_credit": 0}


if __name__ == "__main__":
    if sys.argv[1:]:
        need(len(sys.argv) == 4 and sys.argv[1] == "step", "PRIVATE_TRANSACTION_STEP_ONLY")
        print(json.dumps(step(Path(sys.argv[2]), sys.argv[3]), ensure_ascii=False))
    else:
        print(json.dumps(main(), ensure_ascii=False, indent=2))

"""Exercise interruptions and replay against copies of the actual three books."""
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import mkdtemp

import pair_journal as pair

HERE = pair.HERE
FIXTURES = HERE / "pair_journal_private"
PRIOR_MONTH = pair.PREVIOUS / "MODERATOR_MONTH43_ACCEPTANCE_CANDIDATE.json"
PRIOR_DAY = pair.PREVIOUS / "MODERATOR_DAILY60_ACCEPTANCE_CANDIDATE.json"
DAY = "other39-daily6.61.2023"
MONTH = "month61.31.2017"


def read(path):
    return pair.original.read(path)


def pinned(path):
    return pair.original.pin(path)


def hashes(snapshot):
    return {name: sha256(value).hexdigest() for name, value in snapshot["raw"].items()}


def records(root):
    return [read(root / "month_fixture.json"), pinned(root / "day_fixture.json")]


def interrupt(root, label):
    assert root.is_relative_to(FIXTURES) and root.resolve() == root and os.getpgrp() == os.getpid()
    month, day = pair.writers()
    ledger = month.L
    control, journal = root / label / "control", root / label / "journal"
    candidates = records(root)
    transaction = pair.transaction(month, day, candidates[1])
    boundary = ledger.EVENTS if label == "before_events" else ledger.PROGRESS

    def stop(name):
        if name == boundary:
            os.kill(os.getpid(), signal.SIGKILL)

    with ledger.writer(journal):
        transaction(control, journal, month.shared.snapshot(control), candidates, before_replace=stop)
    raise AssertionError("PRIVATE_CRASH_POINT_NOT_REACHED")


def rehearse():
    month, day = pair.writers()
    ledger = month.L
    official = month.shared.CTL
    source = month.shared.snapshot(official)
    old_month, old_day = read(PRIOR_MONTH), pinned(PRIOR_DAY)
    old_tx = pair.transaction(month, day, old_day)

    FIXTURES.mkdir(exist_ok=True)
    root = Path(mkdtemp(prefix="trial-", dir=FIXTURES))
    prior_control, prior_journal = root / "prior_copy/control", root / "prior_copy/journal"
    prior_control.mkdir(parents=True)
    for name, contents in source["raw"].items():
        ledger.durable(prior_control / name, contents)
    with ledger.writer(prior_journal):
        assert old_tx(prior_control, prior_journal, source, [old_month, old_day]) == []
    assert month.shared.snapshot(prior_control) == source
    pair.original.save(root / "month_fixture.json", {
        "scope": MONTH, "formal_keys": 27267, "independent_samples": 1464,
        "acceptance": {"path": str(root / "month_fixture.json")}, "origin": "PRIVATE_COUNTS_ONLY",
    })
    pair.original.save(root / "day_fixture.json", {
        "task_id": DAY, "keys": 62598, "samples": 72,
        "provenance_route": pair.original.DAY_ROUTE, "origin": "PRIVATE_COUNTS_ONLY",
    })
    candidate = records(root)
    transaction = pair.transaction(month, day, candidate[1])
    trials = []
    for label in ("before_events", "before_progress", "foreign_hash"):
        control, journal = root / label / "control", root / label / "journal"
        control.mkdir(parents=True)
        for name, contents in source["raw"].items():
            ledger.durable(control / name, contents)
        invoked = [sys.executable, "-B", str(Path(__file__).resolve()), "interrupt", str(root), label]
        result = subprocess.run(invoked, start_new_session=True, capture_output=True, timeout=60)
        assert result.returncode == -signal.SIGKILL, result.stderr
        pending = read(journal / "active.json")
        assert pending["tasks"] == [MONTH, DAY] and pending["before"] == hashes(source)
        interrupted = hashes(month.shared.snapshot(control))
        assert interrupted[ledger.PROGRESS] == pending["before"][ledger.PROGRESS]
        assert interrupted[ledger.EVENTS] == pending[
            "before" if label == "before_events" else "after"][ledger.EVENTS]
        with ledger.writer(journal):
            if label == "foreign_hash":
                progress = control / ledger.PROGRESS
                progress.write_bytes(progress.read_bytes() + b" ")
                altered = month.shared.snapshot(control)
                try:
                    pair.recover_owned(month, control, journal, candidate)
                except ValueError as error:
                    assert str(error) == "OFFICIAL_EXPORT_RECOVERY_CONFLICT"
                else:
                    raise AssertionError("FOREIGN_HASH_ACCEPTED")
                assert month.shared.snapshot(control) == altered
                trials.append({"case": label, "actual_child_exit": result.returncode,
                               "rejected": "OFFICIAL_EXPORT_RECOVERY_CONFLICT"})
                continue
            assert pair.recover_owned(month, control, journal, candidate) == [MONTH, DAY]
            settled = month.shared.snapshot(control)
            assert hashes(settled) == pending["after"]
            assert transaction(control, journal, settled, candidate) == []
            assert not (journal / "active.json").exists()
            initial, final = [json.loads(s["raw"][ledger.PROGRESS]) for s in (source, settled)]
            monthly_axis, daily_axis = month.shared.AXIS, day.S.AXIS
            assert (final[monthly_axis]["accepted_bucket_years"], final[monthly_axis]["accepted_keys"]) == (658, 18966486)
            assert (final[daily_axis]["accepted_bucket_years"], final[daily_axis]["accepted_keys"]) == (900, 53699076)
            assert {k: v for k, v in final.items() if k not in (monthly_axis, daily_axis)} == {
                k: v for k, v in initial.items() if k not in (monthly_axis, daily_axis)}
            trials.append({"case": label, "actual_child_exit": result.returncode,
                           "recovered": [MONTH, DAY], "repeat_added": 0})
    assert month.shared.snapshot(official) == source
    result = {"status": "REAL_JOURNAL_PRIVATE_COPY_RECOVERY_PASSED",
              "fixture": str(root), "trials": trials, "prior_actual_pair_duplicate_added": 0,
              "formal_ledger_changes": 0, "native_pair_not_yet_accepted": True}
    pair.original.save(HERE / "MODERATOR_JOINT_JOURNAL_REHEARSAL.json", result)
    print(result["status"])


if __name__ == "__main__":
    assert __debug__
    if sys.argv[1:]:
        mode, folder, label = sys.argv[1:]
        assert mode == "interrupt" and label in ("before_events", "before_progress", "foreign_hash")
        interrupt(Path(folder), label)
    else:
        rehearse()

"""Compose the native monthly and daily export changes into one journal."""
import json
from pathlib import Path
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.with_name("wave29")
LANES = HERE.parents[1]
sys.path.insert(0, str(PREVIOUS))
import accept_recovered_pair as original


def writers():
    sys.path.insert(0, str(HERE.with_name("wave28") / "formal_receive_candidate"))
    from rehearse import writer

    month = writer()
    day = original.module("_actual_daily_adoption", LANES / "daily6/wave2/adopt49.py")
    return month, day


def transaction(month, day, day_ref):
    ledger = month.L
    daily_record = original.checked(day_ref)
    build = day.changes_for
    day_changes = FunctionType(build.__code__, build.__globals__ | {
        "TASK": daily_record["task_id"], "KEYS": daily_record["keys"],
        "SAMPLES": daily_record["samples"], "CANDIDATE": Path(day_ref["path"]),
        "ROUTE": daily_record["provenance_route"],
    })(ledger, day_ref)

    def changes(ctl, snapshot, records):
        monthly_record, daily_candidate = records
        assert daily_candidate == day_ref
        initial = snapshot["raw"]
        month_added, month_after = month.changes(ctl, snapshot, [monthly_record])
        daily_added, result = day_changes(ctl, {"raw": month_after or initial}, [day_ref])
        assert bool(month_added) == bool(daily_added), "PAIR_FORMAL_STATE_SPLIT_REQUIRES_REVIEW"
        if not month_added:
            return [], {}
        order = [monthly_record["scope"], daily_record["task_id"]]
        assert month_added + daily_added == order
        assert result[ledger.INDEX] == initial[ledger.INDEX]
        assert result[ledger.EVENTS].startswith(initial[ledger.EVENTS])
        suffix = result[ledger.EVENTS][len(initial[ledger.EVENTS]):]
        assert [row["slots"] for row in map(json.loads, suffix.splitlines())] == [[task] for task in order]
        assert all(len(blob) <= 16 << 20 for blob in result.values())
        return order, result

    run = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
    run.__kwdefaults__ = ledger.commit.__kwdefaults__
    return run


def recover_owned(month, control, journal, records):
    active = journal / "active.json"
    if not active.is_file():
        return []
    ledger = month.L
    pending = original.read(active)
    expected = [records[0]["scope"], original.checked(records[1])["task_id"]]
    assert pending["tasks"] == expected, "PAIR_FOREIGN_JOURNAL"
    staged = (journal / "staging" / ledger.EVENTS).read_bytes().splitlines()
    assert len(staged) > 2
    events = list(map(json.loads, staged[-2:]))
    assert [row["slots"] for row in events] == [[task] for task in expected]
    assert events[0]["evidence"] == records[0] and events[1]["evidence"] == records[1]
    assert pending["before"][ledger.INDEX] == pending["after"][ledger.INDEX]
    return ledger.recover(control, journal)

"""Read back archived delayed-eligibility reports from their original paths."""

from collections import Counter
import csv
from hashlib import file_digest
import json
from pathlib import Path
import sys

def read(path):
    return json.loads(path.read_text())

def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))

def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    archive = source.parent
    manifest = read(archive / "manifest.json")
    original_check = read(archive / "verification.json")
    for key in ("data", "eligible_keys", "schedule", "verification", "input_interface", "issues", "period_guard_patch"):
        ref = manifest[key]
        path = Path(ref["path"])
        with path.open("rb") as stream:
            assert ref["bytes"] == path.stat().st_size and ref["sha256"] == file_digest(stream, "sha256").hexdigest(), path
    schedule = read(archive / "clock_schedule.json")
    assert schedule == read_csv(archive / "clock_schedule.csv")
    coverage = read_csv(archive / "coverage_by_period.csv")
    changes = read_csv(archive / "membership_changes.csv")
    states = read_csv(archive / "state_changes.csv")
    assert len({row["period_id"] for row in schedule}) == len(schedule) == len(coverage) == len(original_check["period_checks"]) == 192
    observed_changes = Counter((row["period_id"], row["change"]) for row in changes)
    assert len({(row["period_id"], row["security_id"]) for row in changes}) == len(changes)
    assert len({(row["period_id"], row["security_id"]) for row in states}) == len(states)
    assert [row for row in states if row["old_eligible"] != row["new_eligible"]] == changes
    state_only = [row for row in states if row["old_eligible"] == row["new_eligible"]]
    assert all(row["change"] == "STATE_CHANGED_WITH_SAME_ELIGIBILITY" for row in state_only)
    for row, item, check in zip(coverage, schedule, original_check["period_checks"], strict=True):
        month = row["period_id"]
        assert month == item["period_id"] == check["period_id"]
        assert row["decision_date"] == item["decision_date"]
        assert int(row["delayed_eligible"]) == check["eligible"]
        assert int(row["source_denominator"]) == check["source_denominator"]
        assert int(row["added"]) == observed_changes[month, "ADDED"]
        assert int(row["removed"]) == observed_changes[month, "REMOVED"]
    assert sum(int(row["source_denominator"]) for row in coverage) == manifest["source_rows"] == 4041984
    assert sum(int(row["delayed_eligible"]) for row in coverage) == manifest["delayed_eligible_security_periods"] == 489677
    assert len(changes) == manifest["added_membership_events"] + manifest["removed_membership_events"] == 607
    return {"historical_months": len(coverage), "membership_changes": len(changes), "state_only_changes": len(state_only),
            "source_security_months": manifest["source_rows"], "delayed_eligible": manifest["delayed_eligible_security_periods"],
            "strict_original_availability_times_proven": original_check["strict_original_known_at_proven"]}

if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:])), ensure_ascii=False))

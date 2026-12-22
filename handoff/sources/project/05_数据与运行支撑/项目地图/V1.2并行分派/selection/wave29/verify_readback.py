"""Read back the persisted Wave29 exports against the C136 reference and candidate dates."""
import csv
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

import numpy as np

here = Path(__file__).resolve().parent
root = here.parents[4]
report = json.loads((here / "reconciliation.json").read_text())


def require(test, description):
    if not test:
        raise ValueError(description)


def csv_rows(name):
    with (here / name).open(newline="") as file:
        return list(csv.DictReader(file))


with np.load(root / report["inputs"]["c136_array"]["path"], allow_pickle=False) as frozen:
    native = frozen["native"]
    codes = frozen["reason"]
    state = frozen["state"]
    dates = frozen["date"]
    seats_from_source = {
        (str(dates[row]), f"SHARADAR:{native[column]}"):
        (int(row), int(column), int(codes[row, column]))
        for row, column in zip(*np.where(state == 2), strict=True)
        if str(dates[row]) in report["daily"]
    }
detail = csv_rows("unknown_seat_days.csv")
dedup = csv_rows("unknown_by_security.csv")
require(len(detail) == len(seats_from_source) == 3827, "SEAT_ROW_TOTAL")
require(len({(row["date"], row["security_id"]) for row in detail}) == len(detail), "DUPLICATE_SEAT_ROW")
require(len(dedup) == len({r["security_id"] for r in dedup}) == 243, "DEDUP_TOTAL")
candidate_counts = Counter()
by_security = Counter()
for row in detail:
    key = row["date"], row["security_id"]
    pointer = tuple(int(row[key]) for key in ("c136_row", "c136_column", "c136_reason_code"))
    require(seats_from_source[key] == pointer and row["frozen_state"] == "UNKNOWN", "FROZEN_STATE_OR_POINTER_MISMATCH")
    require(not row["actual_project_receipt_at"], "FALSE_PROJECT_RECEIPT")
    by_security[row["security_id"]] += 1
    if row["candidate"].startswith("CANDIDATE_"):
        candidate_counts[row["candidate"].split("_")[1]] += 1
require({row["security_id"]: int(row["seat_days"]) for row in dedup} == by_security, "DEDUP_COUNTS")
require(candidate_counts == {"ELIGIBLE": 51, "EXCLUDED": 96}, "CANDIDATE_TOTAL")
remaining = Counter(row["date"] for row in detail if not row["candidate"].startswith("CANDIDATE_"))
require(remaining == {date: day["research_still_missing"] for date, day in report["daily"].items()}, "DAILY_BALANCE")
require(sum(remaining.values()) == 3680, "UNRESOLVED_TOTAL")
verified_files = 0
for ref in report["inputs"].values():
    if "sha256" not in ref:
        continue
    path = root / ref["path"]
    with path.open("rb") as file:
        actual = hashlib.file_digest(file, "sha256").hexdigest()
    require(actual == ref["sha256"] and path.stat().st_size == ref["bytes"], f"PIN_RECHECK:{ref['path']}")
    verified_files += 1
native_readback = report["original_native_readback"]
require(native_readback == {"held": 16042, "rank_nodes_in_window": 736, "all_rank_nodes": 831,
                            "finite_scores": 0, "formal_credit": 0}, "NATIVE_RESULT")
print(f"PASS independent persisted readback: {len(detail)} exact source pointers, {len(dedup)} IDs, "
      f"{verified_files} source file pins, {sum(candidate_counts.values())} research-only candidate rows.")
if sys.argv[1:] == ["--digest"]:
    for name in ("unknown_seat_days.csv", "unknown_by_security.csv", "reconciliation.json"):
        sha = hashlib.sha256((here / name).read_bytes()).hexdigest()
        print(f"{sha}  {name}")

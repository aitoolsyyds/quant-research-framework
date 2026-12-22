"""Independently read back all audit keys against the persisted frozen roster."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent


def load(name):
    return json.loads((HERE / name).read_text())


report = load("review.json")
rows = load("unknown_keys.json")
work = load("impact_worklist.json")
pending = load("eligible_financial_unknown.json")
pairs = {}
for row in rows:
    key = (row["node"], row["native"])
    assert key not in pairs
    pairs[key] = row
assert len(pairs) == report["unknown_qualification_pairs"] == 1128

frozen_pin, = [r for r in report["inputs"] if Path(r["path"]).name == "premath_rosters.npz"]
snap_pin, = [r for r in report["inputs"] if Path(r["path"]).name == "premath_snapshot.json"]
for pin in (frozen_pin, snap_pin):
    source = Path(pin["path"]).read_bytes()
    assert sha256(source).hexdigest() == pin["sha256"] and len(source) == pin["bytes"]
snap = json.loads(Path(snap_pin["path"]).read_text())
states = {}
cutoffs = {}
with np.load(frozen_pin["path"], allow_pickle=False) as archive:
    for index, data in enumerate(snap["node_order"]):
        node = data["node"]["key"]
        cutoffs[node] = datetime.fromisoformat(data["node"]["asof_at"])
        if node not in report["nodes"]:
            continue
        states[node] = {f"SHARADAR:{archive['native'][i]}":int(archive["reason"][index,i])
                        for i in np.flatnonzero(archive["state"][index] == 2)}
assert set(pairs) == {(node, sid) for node, values in states.items() for sid in values}
for (n, sid), row in pairs.items():
    assert row["qualification"]["reason_code"] == states[n][sid]
    threshold = Fraction(row["rank_threshold_exact"])
    assert threshold == Fraction(report["nodes"][n]["threshold_revenue_ratio_exact"])
    numbers = []
    for record in row["pair"]:
        cell = record["input"]
        if cell:
            assert datetime.fromisoformat(cell["cutoff"]) == cutoffs[record["node"]]
        if cell and cell["state"] == "VALID" and record["status"] == "VALID_CARRIER":
            assert cell["selection_clock"] and datetime.fromisoformat(cell["selection_clock"]) <= cutoffs[record["node"]]
            numbers.append(Fraction(cell["value"]))
    if len(numbers) == 2 and min(numbers) > 0:
        ratio = numbers[0]/numbers[1]
        assert ratio == Fraction(row["candidate_ratio_exact"])
        keys = (-ratio, int(sid.split(":")[-1])), (-threshold,109765)
        category = "FINITE_RANKS_BEFORE_TARGET" if keys[0] < keys[1] else "FINITE_CANNOT_MOVE_TARGET"
    else:
        assert row["candidate_ratio_exact"] is None
        category = ("PROVED_NONPOSITIVE_WITH_FROZEN_CELL" if any(x <= 0 for x in numbers)
                    else "UNRESOLVED_FINANCIAL_PAIR")
    assert category == row["threshold_class"]

priorities = {"FINITE_RANKS_BEFORE_TARGET","UNRESOLVED_FINANCIAL_PAIR"}
assert len(work) == report["threshold_worklist_keys"]
assert len(work) == len({(row["node"],row["native"]) for row in work}) == 685
assert {(row["node"],row["native"]) for row in work} == {
    key for key,row in pairs.items() if row["threshold_class"] in priorities}
assert Counter(row["threshold_class"] for row in rows) == report["outcome_counts"]
assert len(pending) == len({(r["node"],r["native"]) for r in pending}) == 1490
assert not {(r["node"],r["native"]) for r in pending} & pairs.keys()
example = report["case_example"]
assert pairs[(example["node"],example["native"])]["threshold_class"] == "FINITE_RANKS_BEFORE_TARGET"
assert example["original_kernel_rank_with_this_member_only"] == example["original_kernel_rank_before"] + 1
assert report["strict"]["value_status"] == "HELD" and report["strict"]["raw_value"] is None
assert report["strict_keys_adopted"] == report["formal_keys_added"] == 0
print("PASS independent output check: all 1128 frozen UNKNOWN keys, exact tie-aware classifications, "
      "685 impact keys and 1490 disjoint eligible financial gaps")

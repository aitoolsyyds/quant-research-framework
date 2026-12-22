"""Distinguish actual uncounted READY from existing accepted years and teaching fixtures."""
from collections import Counter
import json
from pathlib import Path
import subprocess

from preflight import FACTOR, GOAL, HERE, need, pin, protected_reads, read


def key(row):
    return str(row["year"]), row["native"]


roots = [GOAL, HERE.parent, FACTOR / "本地自动流水线_2026-12-03/technical_adapter", FACTOR / "V1.2全量验收"]
inventory_file = FACTOR / "技术265进度统计/技术265进度_当前.json"
names = subprocess.run(["rg", "--files", "-g", "READY.json", "-g", "NATIVE_READY.json", *map(str, roots)],
                       capture_output=True, text=True, check=True).stdout.splitlines()
protected_reads()
inventory = pin(inventory_file)
doc = read(inventory_file)
computed = {key(row) for row in doc["computed_rows"]}
numeric = {key(row) for row in doc["accepted_rows"]}
structural = {key(row) for row in doc["zero_sample_rows"]}
need(computed == numeric | structural and not numeric & structural, "INVENTORY_HAS_UNRESOLVED_ACCEPTANCE_OVERLAP")
accepted, unmatched, classified = set(), [], Counter()
for filename in names:
    path = Path(filename)
    ready = read(path)
    binding = ready.get("binding", {})
    if binding.get("format") != "NATIVE_SHARED_COMPACT_V1" or "blocks" not in ready:
        classified["other_or_parent_ready"] += 1
        continue
    first = Path(ready["blocks"][0]["path"])
    block = read(first)
    need(binding == block["binding"] and binding["scope"] == [block["native"]], "READY_FIRST_COMMIT_SCOPE_MISMATCH")
    lane = (block["dates"][0][:4], block["native"])
    classified["single_native_ready"] += 1
    if lane in computed:
        accepted.add(lane)
        continue
    catalogue_path = GOAL / "technical_full_history_scope_v1" / f"{lane[0]}.json"
    record = next((r for r in read(catalogue_path)["jobs"] if r["native"] == lane[1]), None)
    unmatched.append({"year": lane[0], "native": lane[1], "ready": pin(path), "keys": ready["keys"],
                      "frozen_job": record, "first_original_block": pin(first)})
need(pin(inventory_file) == inventory, "LIVE_BASELINE_CHANGED_DURING_SCAN")
candidates = [("2012", 195372), ("2013", 195180)]
planned = [("2010", 198188), ("2010", 198252)]
extra = [r for r in unmatched if r["frozen_job"] is not None]
print(json.dumps({
    "status": ("UNCOUNTED_FROZEN_READY_REQUIRES_ACTUAL_A_B_REVIEW" if extra
               else "NO_UNCOUNTED_COMPLETE_ORIGINAL_SECURITY_YEAR_FOUND"),
    "roots": list(map(str, roots)), "inventory": inventory, "baseline_at": doc["at"],
    "computed": doc["calculation_complete"], "structural_zero_sample_security_years": len(structural),
    "with_numeric_sample_security_years": len(numeric), "physical_metadata_count": len(names),
    "classified": classified, "matched_ready_scope_count": len(accepted), "unmatched_frozen": extra,
    "unmatched_outside_frozen_roster": [r for r in unmatched if r["frozen_job"] is None],
    "reserved_2010": planned, "private_cross_year_candidates": candidates,
    "planned_or_candidate_already_in_inventory": sorted((set(candidates) | set(planned)) & computed),
    "market_payload_reads": 0, "formal_credit": 0,
}, ensure_ascii=False, indent=2))

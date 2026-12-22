"""Reconcile existing scope metadata and identify the next permitted candidate."""

from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import numpy as np


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave6"))
import board032 as board
from inventory import classify, markers, year_2010

GOAL, FACTOR = board.GOAL, board.FACTOR
META = FACTOR / "V1.2全量验收"
PLANS = GOAL / "cross26_2013_2023_segmented_production_queue_v1"
OUT = HERE / "2010_B12_original_prefix"


def read(path):
    return board.referenced(board.pin(path))


def reference_counts(request_ref):
    request = board.referenced(request_ref)
    refs = request["input"]
    path = Path(refs["reference_mask"]["path"])
    assert board.pin(path) == refs["reference_mask"]
    with np.load(path, allow_pickle=False) as mask:
        assert set(np.unique(mask["state"])) <= {0, 1, 2}
        assert len(mask["native"]) == request["scope"]["candidates"] == 21052
        counts = {day: int(np.count_nonzero(row == 2))
                  for day, row in zip(mask["dates"].tolist(), mask["state"], strict=True)}
    node_proofs = board.referenced(refs["node_proofs"])["nodes"]
    assert len(node_proofs) == len(counts) and {row["period"] for row in node_proofs} == set(counts)
    return request, counts, dict(reference_mask=refs["reference_mask"], node_proofs=refs["node_proofs"],
                                 earliest=min(counts), latest=max(counts), dates=len(counts),
                                 unknown_min=min(counts.values()), unknown_max=max(counts.values()),
                                 strict_complete_dates=[day for day, count in counts.items() if count == 0])


def artifact_inventory(axis, frozen):
    accepted = axis["accepted_scopes"]
    owners = sorted(path for path in GOAL.glob("cross26*") if path.is_dir())
    owners += [FACTOR / "本地自动流水线_2026-12-03/other39_cross26", HERE.parent, HERE.parents[1] / "cross"]
    owners += sorted(path for path in META.glob("cross26*") if path.is_dir())
    evidence = [classify(path, accepted, frozen) for owner in owners for path in markers(owner)]
    complete = {row["task"] for row in evidence if row["classification"] == "COMPLETE_SIZE_ALREADY_BOOKED"}
    assert complete == set(accepted)
    candidates = [row for row in evidence if row["classification"] == "COMPLETE_SIZE_UNBOOKED_VERIFY_SEPARATELY"]
    without_local_ready = []
    for owner in owners:
        for folder, _, files in os.walk(owner):
            if set(files) & {"RESULT_READY.json", "COMPOSITE_COLLECTION.json"}:
                continue
            parts = {match[1] for file in files if (match := re.fullmatch(r"part(\d+)\.jsonl\.gz", file))}
            ranks = {match[1] for file in files if (match := re.fullmatch(r"ranks(\d+)\.json\.gz", file))}
            if len(parts & ranks) >= 32:
                record = classify(Path(folder).parent / "COMPOSITE_COLLECTION.json", accepted, frozen)
                assert record["classification"] == "COMPLETE_SIZE_ALREADY_BOOKED"
                without_local_ready.append(record)
    old = year_2010(accepted, frozen)
    biggest = max(old, key=lambda row: len(row["paired_offsets"]))
    assert biggest["task"] == "cross26.12.2010" and len(biggest["paired_offsets"]) == 6
    return dict(owners=[str(path) for path in owners], markers=len(evidence),
                counts=dict(Counter(row["classification"] for row in evidence)),
                complete_unbooked=candidates, directory_with_32_pairs_and_parent_booked=without_local_ready,
                unbooked_real_partial_markers=[row for row in evidence if row.get("task") not in accepted
                                              and row.get("task") is not None],
                unbooked_2010=old)


def main():
    progress, _ = board.reconcile(board.S.snapshot(board.OFFICIAL))
    axis = progress[board.AXIS]
    unified = read(META / "historical_scope_current.json")
    line = unified["axis_details"]["cross26"]
    metrics = line["axis_metrics"]
    for key in ("accepted_bucket_years", "planned_bucket_years", "accepted_keys", "planned_keys",
                "prespecified_state_cases", "finite_arithmetic_sample_cases"):
        assert metrics[key] == axis[key], key
    frozen_pin = board.pin(GOAL / "cross26_full_history_scope_audit_v1/SCOPE_AUDIT.json")
    frozen = {row["scope_id"]: row for row in board.referenced(frozen_pin)["rows"]}
    inventory = artifact_inventory(axis, frozen)
    assert not inventory["complete_unbooked"]
    old = read(OUT / "PREFIX_READBACK.json")
    assert old["keys"] == 48672 and old["fixed_state_samples"] == 76 and old["original_compute_exit"] is None

    wave2 = read(HERE.parent / "wave2/SCOPE_AUDIT.json")
    selected = {item["task"].split(".")[-1]: item for item in wave2["booked_full_bundles"]
                if item["task"] in {f"cross26.00.{y}" for y in (2011, 2012, 2024, 2025)}}
    accepted = axis["accepted_scopes"]
    refs = {"2010": (old["request"], old["root_adoption"])}
    for year, row in selected.items():
        assert row["official_acceptance"] == accepted[row["task"]]["evidence"]
        refs[year] = (row["request"], row["official_acceptance"])
    for year in map(str, range(2013, 2024)):
        admission_ref = board.pin(PLANS / "sources" / year / "INPUT_SOURCE_BINDING.json")
        admission = board.referenced(admission_ref)
        assert admission == board.binding.adoption(year)
        refs[year] = (admission["request"], admission_ref)
    assert set(refs) == set(map(str, range(2010, 2026)))
    census = {}
    for year, (request_ref, admission_ref) in sorted(refs.items()):
        request, counts, stats = reference_counts(request_ref)
        assert request["scope"]["year"] == year
        census[year] = dict(request=request_ref, existing_adoption=admission_ref, **stats)
    assert all(not row["strict_complete_dates"] for row in census.values())

    plan_root = PLANS / "plans/2016"
    queue = read(plan_root / "QUEUE.json")
    job, = (row for row in queue["jobs"] if row["id"] == "048_056")
    plan = board.referenced(job["plan"])
    adopted = board.referenced(refs["2016"][1])
    assert plan["request"] == adopted["request"] and plan["gold"] == adopted["gold"]
    assert plan["shared_manifest"] == adopted["capsule"]
    assert plan["source_pins"] == read(HERE.parent / "wave6/PREPARED_PLAN.json")["source_pins"]
    gold = board.referenced(plan["gold"])
    samples = [row for row in gold["values"] if row["key"][0] in plan["selected_endpoint_dates"]]
    assert {tuple(row["key"]) for row in samples} == set(map(tuple, plan["prespecified_sample_keys"]))
    assert len(samples) == 14 and all(row["state"] == "HELD" for row in samples)
    assert plan["offsets"] == [48, 56] and plan["expected_keys"] == 15808
    request, counts, _ = reference_counts(plan["request"])
    dates = plan["selected_endpoint_dates"]
    assert len(dates) == 16 and (dates[0], dates[-1]) == ("2016-03-14", "2016-04-05")
    capsule = board.referenced(plan["shared_manifest"])
    assert capsule["actual_available_at"] is None and capsule["actual_published_at"] is None
    owner = META / "cross26_wave7_2016_00_offsets048_056_run_001"
    assert not owner.exists() and not Path(plan["execution_invocation"]["target"]).exists()
    ps = subprocess.run(["ps", "-axww", "-o", "pid=,state=,command="], check=True, text=True, capture_output=True)
    live_scope = [row for row in ps.stdout.splitlines()
                  if (str(owner) in row or "cross26.00.2016.segment.048_056" in row)
                  and "next_scope.py" not in row]
    assert not live_scope
    lock = board.lock_state()
    assert not lock["acquired"]
    summary = dict(status="PREFIX_REUSED_NEXT_STATE_ONLY_SEGMENT_IDENTIFIED_STRICT_RANK_BLOCKED", at=board.now(),
                   official_axis=line, current_unified=board.pin(META / "historical_scope_current.json"),
                   frozen_scope_map=frozen_pin, wave15=board.pin(HERE.parents[1] / "cross/wave15/RESULT.json"),
                   inventory=inventory, prefix_readback=board.pin(OUT / "PREFIX_READBACK.json"),
                   remaining_2010_b12=dict(offsets=old["remaining_offsets"], keys=frozen[old["task"]]["keys"] - old["keys"],
                                          samples=312-old["fixed_state_samples"], historical_native_exit=None),
                   reference_census=census, observed_reference_rows=sum(row["dates"] for row in census.values()),
                   next_2016_state_candidate=dict(task="cross26.00.2016.segment.048_056",
                       source_queue=board.pin(plan_root / "QUEUE.json"), frozen_plan=job["plan"], request=plan["request"],
                       gold=plan["gold"], prepared_capsule=plan["shared_manifest"], existing_input_adoption=refs["2016"][1],
                       source_pins=204, offsets=plan["offsets"], dates=dates, expected_keys=15808, fixed_state_samples=14,
                       fixed_finite_samples=0, unknown_by_date={day:counts[day] for day in dates},
                       original_resource_caps=request["caps"], proposed_owner=str(owner), active_exact_owners=live_scope,
                       current_production_authorization=None, actual_project_historical_intake=None,
                       strict_eligibility_closure=False),
                   live_lock_observation=lock, shared_lock_acquisitions=0,
                   new_calculation_launches=0, official_writes=0)
    path = HERE / "NEXT_SCOPE_READBACK.json"
    with path.open("x", encoding="utf-8") as out:
        json.dump(summary, out, indent=2, ensure_ascii=False)
        out.write("\n")
    assert read(path) == summary
    print(json.dumps(dict(evidence=board.pin(path), markers=inventory["markers"],
                          reference_rows=summary["observed_reference_rows"],
                          strict_complete_dates=0, technical_or_other_lock_holders=lock["observed_open_pids"])))


if __name__ == "__main__":
    main()

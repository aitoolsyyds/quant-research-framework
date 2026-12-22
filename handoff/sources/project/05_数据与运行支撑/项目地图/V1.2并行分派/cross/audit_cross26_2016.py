"""Read-only reconstruction of the frozen 2016 reference roster and completed segment."""

from collections import Counter
from datetime import datetime, timedelta
import gzip
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import subprocess

import numpy as np


HERE = Path(__file__).resolve().parent
BOARD = HERE.parents[3] / "因子研究与量化选股"
GOAL = BOARD / "Goal接手推进_2026-12-03"
PLANS = GOAL / "cross26_2013_2023_segmented_production_queue_v1/plans/2016"
LEGACY = GOAL / "cross26_2016_independent_execution_v2/years/2016/native"
SCOPE = "cross26.00.2016"
SEGMENT = "000_008"


def pin(path, raw=None):
    raw = path.read_bytes() if raw is None else raw
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def frozen(reference):
    path = Path(reference["path"])
    raw = path.read_bytes()
    assert path.is_relative_to(BOARD) and pin(path, raw) == reference, path
    return raw


def document(reference):
    return json.loads(frozen(reference))


def array(reference):
    with np.load(BytesIO(frozen(reference)), allow_pickle=False) as data:
        return {name: data[name] for name in data.files}


def qualification(request):
    bindings = request["input"]
    reference = array(bindings["reference_mask"])
    output = array(bindings["output_mask"])
    proof = document(bindings["node_proofs"])
    calendar = document(bindings["calendar"])["calendar"]
    sessions = {row["period_id"]: row for row in calendar}
    names = reference["native"]
    days = reference["dates"].tolist()
    assert len(sessions) == len(calendar)
    assert len(names) == len(set(names)) == 21052 and np.array_equal(names, output["native"])
    assert reference["state"].shape == (len(days), len(names)) and days == sorted(set(days))
    assert set(np.unique(reference["state"]).tolist()) == {0, 1, 2}
    assert days == [node["period"] for node in proof["nodes"]]
    assert proof["actual_available_at"] is proof["actual_published_at"] is None

    sources = {}
    counts = {}
    unknown_causes = Counter()
    for node, state in zip(proof["nodes"], reference["state"], strict=True):
        day = node["period"]
        source_key = node["source_array"]["path"]
        if source_key not in sources:
            sources[source_key] = (node["source_array"], node["source_index"],
                                   array(node["source_array"]), document(node["source_index"]))
        mask_ref, index_ref, mask, index = sources[source_key]
        assert (mask_ref, index_ref) == (node["source_array"], node["source_index"])
        row = node["row"]
        appointment = index["appointments"][row]
        assert index["state_codes"] == {"EXCLUDED": 0, "ELIGIBLE": 1, "UNKNOWN": 2}
        assert np.array_equal(names, mask["native"]) and np.array_equal(state, mask["state"][row])
        assert mask["date"][row] == appointment["decision_session"] == day
        assert node["asof_at"] == node["known_at"] == sessions[day]["close_at"] == appointment["qualification_asof_at"]
        assert node["complete"] is True and node["locator"] == f"C136_DECISION_ROW:{mask_ref['sha256']}:{row}"
        excluded, eligible, unknown = map(int, np.bincount(state, minlength=3))
        counts[day] = {"excluded": excluded, "eligible": eligible, "unknown": unknown,
                       "own_asof": node["asof_at"], "locator": node["locator"]}
        codebook = index["reason_codes_by_decision_date"][day]
        reason_by_code = {code: label for label, code in codebook.items()}
        assert len(reason_by_code) == len(codebook)
        unknown_reasons = Counter(map(int, mask["reason"][row][state == 2]))
        assert all(reason_by_code[code].startswith("UNKNOWN_") for code in unknown_reasons)
        unknown_causes.update({reason_by_code[code]: total for code, total in unknown_reasons.items()})

    observed = output["observations"].tolist()
    decisions = output["date"].tolist()
    assert len(observed) == len(set(observed)) == request["scope"]["output_sessions"]
    assert output["state"].shape == (len(observed), len(names))
    _, _, original, index = next(record for record in sources.values() if record[3]["observation_year"] == "2016")
    assert np.array_equal(output["state"], original["state"]) and np.array_equal(output["date"], original["date"])
    assert observed == [row["observation_session"] for row in index["appointments"]]
    appointments = dict(zip(observed, index["appointments"], strict=True))
    for day, decision in zip(observed, decisions, strict=True):
        assert appointments[day]["decision_session"] == decision

    return counts, output, appointments, {
        "candidate_securities": len(names),
        "reference_nodes": len(days),
        "reference_first": days[0],
        "reference_last": days[-1],
        "all_known_membership_nodes": sum(row["unknown"] == 0 for row in counts.values()),
        "unknown_candidate_session_pairs": sum(row["unknown"] for row in counts.values()),
        "unknown_per_node_range": [min(row["unknown"] for row in counts.values()),
                                   max(row["unknown"] for row in counts.values())],
        "unknown_state_reason_histogram": dict(unknown_causes),
        "reason_encoding": index["reason_encoding"],
        "source_masks_and_indexes": [entry for record in sources.values() for entry in record[:2]],
        "strict_source_availability_proven": False,
    }


def verify_segment(plan, completion, counts, output, appointments):
    validation = completion["validated_group"]
    report = document(validation["proof"])
    terminal = document(validation["check_exit"])
    launch = document(validation["check_launch"])
    computed = document(report["exit"])
    compute_launch = document(report["launch"])
    partial = document(report["partial_check"])
    ready = document(report["segment_ready"])
    for end, start in ((terminal, launch), (computed, compute_launch)):
        assert end["native_exit"] == 0 and end["reason"] is None
        assert end["pid"] == start["pid"] and end["identity"] == start["identity"]
    assert launch["argv"] == validation["expected_validation_argv"]
    assert ready["request"] == plan["request"] == report["request"]
    assert ready["files"] == report["pairs"] and plan["offsets"] == [0, 8]
    assert partial["complete"] is False and report["formal_credit"] == 0

    days = plan["selected_endpoint_dates"]
    source_ids = [source["source_id"] for source in document(plan["request"])["sources"]]
    ground_truth = document(plan["gold"])
    assert ground_truth["production_factor_results_opened"] is False
    assert ground_truth["production_operators_imported"] is False
    samples = {tuple(row["key"]): row for row in ground_truth["values"] if row["key"][0] in days}
    names = output["native"]
    selected = set(days)
    expected = {
        (day, int(native), source, "raw")
        for day, states in zip(output["observations"].tolist(), output["state"], strict=True) if day in selected
        for native in names[(states == 1) & (names % 64 == plan["scope"]["bucket"])]
        for source in source_ids
    }
    assert len(source_ids) == len(set(source_ids)) == 26
    files = {Path(ref["path"]).name: ref for ref in ready["files"]}
    seen = set()
    sample_seen = set()
    checked_rank_nodes = set()
    output_rank_links = 0
    for offset in plan["offsets"]:
        rank = json.loads(gzip.decompress(frozen(files[f"ranks{offset:03d}.json.gz"])))
        checked_rank_nodes.update(rank)
        for identifier, item in rank.items():
            day = identifier.rsplit("|", 1)[-1]
            roster = counts[day]
            assert item["qualification_source"] == roster
            assert item["qualified_reference_n"] == roster["eligible"] and roster["unknown"] > 0
            assert any("UNRESOLVED_REFERENCE_POOL" in reason for reason in item["held_reasons"])
            assert all(child["digest"] in rank for child in item["children"])

        for line in gzip.decompress(frozen(files[f"part{offset:03d}.jsonl.gz"])).splitlines():
            row = json.loads(line)
            day = row["period"]
            key = (day, row["native"], row["source_id"], row["component"])
            assert key in expected and key not in seen
            seen.add(key)
            assert row["raw"] is row["exact"] is None and row["state"] == "HELD"
            assert row["actual_available_at"] is row["actual_published_at"] is None and row["origin"] == "REAL"
            appointment = appointments[day]
            assert row["qualification_model_at"] == appointment["qualification_asof_at"]
            assert row["signal_at"] == appointment["score_at"]
            assert datetime.fromisoformat(row["signal_at"]) - datetime.fromisoformat(row["qualification_model_at"]) == timedelta(seconds=1)
            assert datetime.fromisoformat(row["latest_input_at"]) <= datetime.fromisoformat(row["signal_at"])
            parents = row["trace"]["parent_node_ids"]
            assert parents and all(identifier in rank for identifier in parents)
            output_rank_links += len(parents)
            if key in samples:
                target = samples[key]
                assert target["state"] == row["state"] and target["raw"] is target["exact"] is None
                assert any("UNRESOLVED_REFERENCE_POOL" in reason for reason in row["reasons"])
                sample_seen.add(key)
    assert seen == expected and len(seen) == partial["full_keys"] == plan["expected_keys"]
    assert len(checked_rank_nodes) == partial["distinct_rank_nodes"] and output_rank_links == partial["output_rank_links"]
    assert sample_seen == samples.keys() and len(samples) == partial["independent_samples"] == 38
    return {"sessions": len(days), "expected_year_sessions": plan["full_output_endpoints"],
            "first": days[0], "last": days[-1], "keys": len(seen), "states": {"HELD": len(seen)},
            "prespecified_state_samples": len(sample_seen), "finite_numeric_samples": 0,
            "checked_distinct_rank_nodes": len(checked_rank_nodes), "output_rank_links": output_rank_links,
            "historical_compute_exit_code": computed["native_exit"], "historical_check_exit_code": terminal["native_exit"],
            "historical_compute": report["exit"], "historical_check": validation["check_exit"],
            "historical_partial_check": report["partial_check"], "unchanged_output_artifacts": ready["files"],
            "formal_credit": 0}


def main():
    index_path = BOARD / "V1.2全量验收/factor_scope_readback.json"
    cross_axis = json.loads(index_path.read_bytes())["axes"]["OTHER39_cross26_formal_state_axis_current"]
    assert SCOPE not in cross_axis["accepted_scopes"]
    ledger_path = BOARD / "中控/新中控接手_2026-12-01/验收记录.jsonl"
    assert SCOPE not in ledger_path.read_text()
    queue_path = PLANS / "QUEUE.json"
    queue = json.loads(queue_path.read_bytes())
    first = queue["jobs"][0]
    assert queue["scope"] == SCOPE and first["id"] == SEGMENT
    plan = document(first["plan"])
    request = document(plan["request"])
    counts, output, appointments, reference = qualification(request)
    completed_path = Path(first["directory"]) / "COMPLETED.json"
    checked = verify_segment(plan, json.loads(completed_path.read_bytes()), counts, output, appointments)

    next_path = LEGACY / f"{SCOPE}.segment.016_024"
    next_launch = json.loads((next_path / "compute.launch.json").read_bytes())
    next_plan_ref = queue["jobs"][1]["plan"]
    invocation = document(next_plan_ref)["execution_invocation"]
    running = subprocess.run(["ps", "-p", str(next_launch["pid"]), "-o", "stat=,command="],
                             text=True, capture_output=True, check=False)
    assert next_launch["argv"] == invocation["expected_segment_argv"]
    assert next_launch["argv"][-1] == invocation["target"] == str(PLANS / "segments/016_024/output")
    assert not (next_path / "compute.exit.json").exists()
    assert not list(Path(next_launch["argv"][-1]).iterdir())
    assert running.returncode == 1 and not running.stdout.strip()
    print(json.dumps({
        "scope": SCOPE, "status": "PARTIAL_INDEPENDENT_READBACK_OK_FULL_YEAR_OPEN",
        "formal_baseline": pin(index_path), "formal_ledger": pin(ledger_path), "queue": pin(queue_path),
        "segment_plan": first["plan"], "request": plan["request"], "completion": pin(completed_path),
        "reference_inputs": {name: request["input"][name] for name in
                             ("calendar", "reference_mask", "output_mask", "node_proofs")},
        "reference": reference, "segment": checked,
        "next_historical_segment": {"status": "EXIT_UNKNOWN_NO_OUTPUT", "recorded_pid": next_launch["pid"],
                                    "pid_present": False, "launch": pin(next_path / "compute.launch.json"),
                                    "frozen_plan": next_plan_ref, "old_only_target": invocation["target"],
                                    "producer": invocation["program"],
                                    "total_remaining_endpoint_sessions": plan["full_output_endpoints"] - checked["sessions"]},
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

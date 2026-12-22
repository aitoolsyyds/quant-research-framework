"""Identify the untouched historical 44/2010 outputs that can go directly to B."""
import ast
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys

HERE = Path(__file__).resolve().parent
TECH = HERE.parent
PROJECT = TECH.parents[3]
FACTOR = PROJECT / "因子研究与量化选股"
HISTORY = FACTOR / "Goal接手推进_2026-12-03"
PREP = HISTORY / "technical44_preparation"
PROD = HISTORY / "technical44_native_run_v1"
CHECK_ROOT = HISTORY / "technical44_mapped_check_v1"
COVERAGE = FACTOR / "技术265进度统计/技术265进度_当前.json"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"


def need(condition, problem):
    if not condition:
        raise ValueError(problem)


def pin(path, raw=None):
    raw = path.read_bytes() if raw is None else raw
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def load(path):
    raw = path.read_bytes()
    return pin(path, raw), json.loads(raw)


def exact(ref, role=None):
    path = Path(ref["path"])
    need(path.is_file() and (role is None or path == role) and path.resolve() == path, "ORIGINAL_PATH_ROLE:" + str(path))
    got, doc = load(path)
    need(ref == got, "ORIGINAL_PIN_DRIFT:" + str(path))
    return doc


def read_sides():
    prep_ref, prep = load(PREP / "PLAN.json")
    annual = exact(prep["annual_plan"])
    expected = exact(annual["original_expectation"])
    stc = exact(annual["stc"]["ready"])
    deps = exact(annual["ordered_dependencies"])
    need(expected["before_production"] is True and stc["actual_producer_outputs_read"] == 0,
         "EXPECTED_PROVENANCE_NOT_BEFORE_PRODUCTION")
    sample_rows = expected["expected_rows"] + stc["expected_rows"]
    unique = {tuple(rec["key"]) for rec in sample_rows}
    need(len(unique) == len(sample_rows) == prep["complete_check_sample_count"] == 56
         and {tuple(r["key"]) for r in deps if tuple(r["key"]) in unique} == unique
         and annual["components"] == 316 and annual["component_definition_count"] == 265,
         "FROZEN_56_OR_316_DRIFT")
    need(sum(v["keys"] for v in prep["source_map"].values()) == 3208032
         and set(prep["source_map"]) == set(annual["native_schedule"]) and len(prep["source_map"]) == 44,
         "ORIGINAL_WHOLE_BUCKET_DRIFT")
    for sample in sample_rows:
        date, native, *_ = sample["key"]
        need(date in prep["source_map"][native.rsplit(":", 1)[1]]["dates"], "FROZEN_SAMPLE_DATE_OUTSIDE_ORIGINAL_SCOPE")
    return prep_ref, prep, annual, sample_rows


def phase(native, ordinal):
    task = f"{native}_segment{ordinal:03}"
    directory = PROD / "native" / task
    launch_ref, launch = load(directory / "compute.launch.json")
    exit_ref, exit = load(directory / "compute.exit.json")
    need(launch["argv"] == [str(PROJECT / ".venv-qlib/bin/python"), "-B", "-u", str(PROD / "recover.py"), "compute", task]
         and launch["rss_cap"] == 1 << 30 and launch["pid"] == exit["pid"]
         and launch["identity"] == exit["identity"] and exit["source"] == "OWN_SUBPROCESS_WAIT"
         and type(exit["native_exit"]) is int and exit["effects"] is False,
         "UNBOUND_ORIGINAL_COMPUTE_WAIT:" + task)
    proof = {"launch": launch_ref, "wait": exit_ref, "pid": exit["pid"], "end_code": exit["native_exit"],
             "seconds": exit["seconds"], "rss_bytes": exit["peak_sampled_rss"]}
    if exit["native_exit"] == 0:
        result_ref, witness = load(PROD / "segments" / f"{task}.json")
        need(witness["pid"] == exit["pid"] and witness["task"] == task and witness["native"] == native
             and witness["independent_sample_acceptance"] is False, "A_RESULT_NOT_FROM_GENUINE_CHILD:" + task)
        proof["result"] = result_ref
        return proof, witness["result"]
    return proof, None


def readiness(source, planned, samples):
    native = source["native"]
    dates, binding = source["dates"], source["expected_binding"]
    root = Path(source["output_root"])
    folder = root / str(native)
    scope = root / "SCOPE.json"
    need(dates == planned["days"] and source["keys"] == planned["keys"] == 316 * len(dates)
         and root == PREP / "runs" / str(native) and root.resolve() == root, "ORIGINAL_MEMBER_DATE_OR_OWNER_CHANGED")
    order = list(reversed(range(0, len(dates), 4)))
    offsets = [offset for offset in order if (folder / f"block_{offset:03}/COMMIT.json").is_file()]
    observed = list(folder.glob("block_*/COMMIT.json"))
    need(offsets == order[:len(offsets)] and len(offsets) == len(observed), "ORIGINAL_COMMIT_PREFIX_HAS_GAP")
    rows, results, committed, total_bytes, states = [], [], 0, 0, Counter()
    for idx in range(1, (len(order) + 11) // 12 + 1):
        path = PROD / "native" / f"{native}_segment{idx:03}" / "compute.exit.json"
        if not path.is_file():
            break
        item, result = phase(native, idx)
        rows.append(item)
        if result is None:
            break
        results.append(result)
        if result["complete"]:
            break
    if not offsets:
        need(not rows and not (folder / "source_frame").exists() and not (root / "READY.json").exists(), "UNEXPECTED_PARTIAL_OWNER")
        return {"native": native, "status": "UNSTARTED", "planned_keys": planned["keys"], "committed_keys": 0,
                "planned_blocks": len(order), "committed_blocks": 0}
    need(load(scope)[1] == binding and rows, "CURRENT_SCOPE_OR_NATIVE_WAITS_ABSENT")
    coord = folder / "coordinate_window.parquet"
    frame = folder / "source_frame"
    frame_ref, manifest = load(frame / "window_manifest.json")
    boundary_ref, boundary = load(frame / "BOUNDARY.json")
    limits = boundary["boundary"]
    need(manifest["binding"] == binding | {"native": native, "end": dates[-1]}
         and (frame / "window.parquet").stat().st_size == manifest["parquet"]["bytes"]
         and limits["native_id"] == native and limits["qualification_target_sha256"] == binding["schedule"],
         "ORIGINAL_FULL_WINDOW_BINDING_DRIFT")
    for offset in offsets:
        part = folder / f"block_{offset:03}"
        ref, commit = load(part / "COMMIT.json")
        need(commit["binding"] == binding and commit["native"] == native and commit["dates"] == dates[offset:offset+4]
             and commit["keys"] == 316 * len(commit["dates"]) == sum(commit["states"].values())
             and Path(commit["window"]["path"]) == coord and coord.stat().st_size == commit["window"]["bytes"],
             "ORIGINAL_BLOCK_SCOPE_OR_COORDINATE_DRIFT")
        seen = set()
        for role, table in commit["tables"].items():
            path = part / (role + ".parquet")
            need(table["path"] == str(path) and path.resolve() == path and path.stat().st_size == table["bytes"],
                 "ORIGINAL_COMMIT_MEMBER_DRIFT")
            total_bytes += table["bytes"]
            seen.add(role)
        need(seen == {"facts", "clock", "contract", "envelope", "evidence_refs", "path_refs", "shared"}, "EXACT_COMPACT_SEVEN_MEMBERS")
        committed += commit["keys"]
        states.update(commit["states"])
    complete = len(order) == len(offsets) and bool(results and results[-1]["complete"])
    work = {"native": native, "root": str(root), "planned_keys": source["keys"], "committed_keys": committed,
            "planned_blocks": len(order), "committed_blocks": len(offsets), "first_date": dates[0], "last_date": dates[-1],
            "committed_offsets": offsets, "states": dict(states), "encoded_table_bytes": total_bytes, "source_frame": frame_ref,
            "boundary": boundary_ref, "a_phases": rows, "frozen_b_samples": len(samples),
            "frozen_sample_states": dict(Counter(row["state"] for row in samples)),
            "frozen_sample_keys": [row["key"] for row in samples]}
    if not complete:
        need(not (root / "READY.json").exists(), "PARTIAL_OWNER_HAS_COMPLETE_READY")
        return work | {"status": "PARTIAL_PRESERVE_ORIGINAL_FAILURE"}
    root_ref, r = load(root / "READY.json")
    nref, = r["natives"]
    inner = exact(nref, folder / "READY.json")
    need(committed == source["keys"] == r["keys"] == inner["keys"] and r["binding"] == inner["binding"] == binding
         and r["states"] == inner["states"] == states and len(inner["blocks"]) == len(order)
         and rows[-1]["end_code"] == 0 and results[-1]["ready"] == root_ref,
         "COMPLETED_A_DOES_NOT_OWN_ORIGINAL_FINAL_READY")
    for offset, ref in zip(order, inner["blocks"], strict=True):
        need(ref == pin(folder / f"block_{offset:03}/COMMIT.json"), "READY_COMMIT_HASH_DRIFT")
    return work | {"status": "READY_FOR_ORIGINAL_B_ONLY", "ready": root_ref, "native_ready": nref}


def summary():
    start = datetime.now(timezone.utc).isoformat()
    prep_ref, prep, annual, samples = read_sides()
    report_ref, report = load(COVERAGE)
    acceptance = {x["native"] for x in report["accepted_rows"] + report["zero_sample_rows"] if x["year"] == "2010"}
    replacement = {row["native"]: row for row in report["computed_rows"] if row["year"] == "2010"}
    rows = [readiness(source, annual["native_schedule"][sid],
                      [s for s in samples if s["key"][1] == "SHARADAR:" + sid])
            for sid, source in prep["source_map"].items() if not source["retained"]]
    ready = [r for r in rows if r["status"] == "READY_FOR_ORIGINAL_B_ONLY"]
    need(len(ready) == 32 and all(r["native"] not in acceptance and replacement[r["native"]]["output"] == r["root"] for r in ready),
         "CURRENT_ACCEPTANCE_OR_OWNER_CHANGED")
    need(not (CHECK_ROOT / "TERMINAL.json").exists() and not (PROD / "COMPUTE_TERMINAL.json").exists(), "OLD_BUCKET_TERMINAL_NOW_EXISTS")
    formal_ref, formal = load(CONTROL / "阶段进度百分比_当前.json")
    axis = formal.get("PRICE265_formal_axis_current", {})
    need("tech265.44.2010" not in axis.get("accepted_scopes", []), "ALREADY_FORMALLY_POSTED")
    raw = (CONTROL / "验收记录.jsonl").read_bytes()
    formal_events = [json.loads(line) for line in raw.splitlines() if b'PRICE265_COMPLETE_BUCKETYEAR_ACCEPTED_V1' in line]
    need(not any("tech265.44.2010" in json.dumps(row) for row in formal_events), "ALREADY_FORMALLY_POSTED_EVENT")
    wall = [sum(x["seconds"] for x in row["a_phases"]) for row in ready]
    host = subprocess.check_output(["/usr/bin/uptime"], text=True).strip()
    proc = subprocess.check_output(["/bin/ps", "-ww", "-axo", "pid=,ppid=,etime=,time=,%cpu=,rss=,comm="], text=True)
    running = [line.strip() for line in proc.splitlines() if "/Python" in line][:12]
    need(report_ref == pin(COVERAGE), "CURRENT_PROGRESS_REPLACED_DURING_READ")
    return {"status": "READ_ONLY_B_REUSE_44_2010", "observed_from": start, "observed_to": datetime.now(timezone.utc).isoformat(),
            "unified_cover": report_ref, "unified_at": report["at"], "original_plan": prep_ref, "formal_progress": formal_ref,
            "target_keys": 3208032, "target_security_years": 44, "ready_for_b": ready,
            "retained_already_accepted": 122988,
            "still_incomplete": [r for r in rows if r not in ready],
            "computed_without_b": {"security_years": 32, "keys": sum(r["committed_keys"] for r in ready),
                                   "frozen_samples": sum(r["frozen_b_samples"] for r in ready),
                                   "blocks": sum(r["committed_blocks"] for r in ready),
                                   "whole_a_runner_hours": sum(wall) / 3600,
                                   "a_native_year_seconds_median": statistics.median(wall),
                                   "a_native_year_seconds_range": [min(wall), max(wall)],
                                   "a_peak_single_sampled_rss_bytes": max(x["rss_bytes"] for r in ready for x in r["a_phases"])},
            "official_44_2010_events": 0, "host_observed": {"uptime": host, "python_processes": running},
            "opened_price_data": False, "parquet_payload_reads": 0, "production_lock_opened": False,
            "production_started": False, "formal_write": False}


if __name__ == "__main__":
    need(sys.argv[1:] == ["audit"], "ONLY_READ_ONLY_AUDIT")
    print(json.dumps(summary(), ensure_ascii=False, indent=2))

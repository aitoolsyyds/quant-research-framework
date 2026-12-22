"""Read back actual exits, physical outputs, frozen keys, and original B receipts."""
from collections import Counter
import json
from pathlib import Path
import sys

from lanes import count_contract
from schedule import NATIVES, PHASES
from shared import MEMORY_CAP, PROJECT, SCOPE, WAVE, checked, need, pin, read, wire, write


def successful(run, label):
    process = run / "processes" / f"{label}.json"
    if not process.is_file():
        return None
    witness = read(process)
    if witness["exit"] != 0:
        return None
    launch = read(process.with_name(process.stem + ".launch.json"))
    record = read(checked(witness["receipt"], run / "receipts" / f"{label}.json"))
    start_pid, return_pid = launch["pid"], witness["pid"]
    need(start_pid == return_pid == record["pid"] and launch["argv"] == witness["argv"]
         and witness["resource_stop"] is None and witness["peak_sampled_rss"] < MEMORY_CAP
         and set(witness["thread_environment"].values()) == {"2"}, "Exact worker wait and resource limits")
    for member in ("stdout", "stderr", "resource_samples"):
        checked(witness[member])
    return witness, record


def stage_times(worker, record):
    return dict(native_wall=record["native_phase_wall_s"], native_cpu=record["native_phase_cpu_s"],
                cache_proof=record["cache"].get("proof_s", 0), cache_read=record["cache"].get("read_s", 0),
                cache_export=record["cache"].get("export_s", 0), cache_atomic_write=record["cache"].get("atomic_write_s", 0),
                end_to_end_worker=worker["elapsed_s"], stage_verify=record["verification_wall_s"],
                rss_bytes=record["peak_rss"], worker_pid=worker["pid"])


def paired_blocks(case, cold, hot):
    sealed = {Path(ref["path"]).parent.name: ref for ref in case["all_commits"]}
    need(cold["status"] == hot["status"] == "PASS"
         and cold["input_request_sha256"] == hot["input_request_sha256"]
         and cold["source_files"] == hot["source_files"] and cold["boundary"] == hot["boundary"]
         and cold["prefix_count"] == hot["prefix_count"] and cold["fixed_b_sample_keys"] == hot["fixed_b_sample_keys"]
         and cold["original_code"] == hot["original_code"] and cold["raw_price_opens"] == hot["raw_price_opens"] == 0,
         "Frozen input and formulas equal across cold and hot")
    paired = []
    for c, h in zip(cold["new_blocks"], hot["new_blocks"], strict=True):
        block = f"block_{c['offset']:03d}"
        ref_path = checked(sealed[block])
        original = read(ref_path)
        c_path = checked(c["candidate"])
        h_path = checked(h["candidate"])
        cold_commit, hot_commit = read(c_path), read(h_path)
        fields = ("dates", "canonical", "keys", "states", "native", "binding")
        need(c["original"] == h["original"] == pin(ref_path) and not any(
             item["differing_fields"] or item["differing_tables"] for item in (c, h)) and all(
             cold_commit[k] == hot_commit[k] == original[k] for k in fields), "Exact original keys, rows, and states")
        need(cold_commit["tables"] == c["tables"] and hot_commit["tables"] == h["tables"]
             and set(c["tables"]) == set(h["tables"]) == set(original["tables"]) and len(c["tables"]) == 7,
             "Exact seven-table commit")
        inputs = ((original, ref_path.parent), (cold_commit, c_path.parent), (hot_commit, h_path.parent))
        for name in c["tables"]:
            pins = [doc["tables"][name] for doc, _ in inputs]
            for table, (_, folder) in zip(pins, inputs, strict=True):
                checked(table, folder / f"{name}.parquet")
            need(len({(table["bytes"], table["sha256"]) for table in pins}) == 1, "Physical table differs " + name)
        windows = []
        for doc, folder in inputs:
            window = doc["window"]
            checked(window, folder.parent / "coordinate_window.parquet")
            windows.append((window["bytes"], window["sha256"]))
        need(len(set(windows)) == 1, "Coordinate Parquet differs")
        paired.append(dict(offset=c["offset"], dates=original["dates"], keys=original["keys"], states=original["states"],
                           canonical=original["canonical"], original=pin(ref_path), cold=c["candidate"],
                           hot=h["candidate"], physical_table_digests={k: v["sha256"] for k, v in c["tables"].items()},
                           coordinate_digest=windows[0][1]))
    return paired


def axis(run, case):
    native = case["native"]
    phases, blocks, exits = [], [], {}
    side_logs = {"cold": [], "hot": []}
    notes = []
    for number in range(len(PHASES) + 1):
        labels = [f"{native}_{side}_{number:02d}" for side in side_logs]
        found = {side: successful(run, label) for side, label in zip(side_logs, labels, strict=True)}
        for side, item in found.items():
            if item is not None:
                side_logs[side].append(item)
        if any(item is None for item in found.values()):
            continue
        (cold_wait, cold), (hot_wait, hot) = found.values()
        for side, wait, record in (("cold", cold_wait, cold), ("hot", hot_wait, hot)):
            need(wait["pid"] not in exits, "Unique process per phase")
            exits[wait["pid"]] = wait["label"]
            checked(record["journal"])
        values = paired_blocks(case, cold, hot)
        expected = 1 if number == 0 else PHASES[number-1][1]
        need(len(values) == expected, "Prespecified real new block count")
        cache = hot["cache"]
        if number == 0:
            if cache["status"] == "SEALED":
                active = checked(cache["snapshot"])
                need(cache["written_bytes"] == active.stat().st_size, "Installed actual cache bytes")
        else:
            first = side_logs["hot"][0][1]["cache"]
            need(cache["snapshot"] == first["snapshot"], "Same actual cache across restarts")
            if cache["status"] == "HIT":
                need(cache["loaded"] == 3 and cache["written_bytes"] == 0, "Verified trajectory import")
            else:
                notes.append(dict(phase=number, status=cache["status"], reason=cache.get("reason")))
        blocks.extend(values)
        phases.append(dict(phase=number, geometry=dict(first=cold["prefix_count"], count=expected),
                           elapsed_order=[r["label"] for r in sorted((cold_wait, hot_wait), key=lambda r: r["started_at"])],
                           cold=stage_times(cold_wait, cold), hot=stage_times(hot_wait, hot),
                           hot_cache_status=cache["status"], hot_numeric_counts=cache.get("counts", {}),
                           cold_evidence=cold_wait["receipt"], hot_evidence=hot_wait["receipt"]))

    statuses = {}
    for path in sorted((run / "processes").glob(f"{native}_*.json")):
        if not path.name.endswith(".launch.json"):
            worker = read(path)
            if worker.get("exit") != 0:
                statuses[path.stem] = {"process": pin(path), "exit": worker["exit"], "receipt": worker.get("receipt"),
                                       "stderr": worker.get("stderr"), "resource_stop": worker.get("resource_stop")}
    counts = dict(cold=sum(v["result"]["published"] for _, v in side_logs["cold"]),
                  hot=sum(v["result"]["published"] for _, v in side_logs["hot"]))
    finish = {}
    for side in side_logs:
        prefix = f"{native}_b_{side}"
        labels = [prefix] + [path.stem for path in sorted((run / "processes").glob(prefix + "_*.json"))
                             if not path.name.endswith(".launch.json")]
        found = next((value for label in labels if (value := successful(run, label)) is not None), None)
        if found is None:
            continue
        proc, b = found
        need(b["status"] == "PASS_ORIGINAL_B" and b["counts"] == count_contract(case)
             and b["candidate_cache_reads"] == 0
             and b["source_ready"] == side_logs[side][-1][1]["result"]["ready"]
             and len(b["frozen_samples"]) == case["original_fixed_numeric_sample_count"], "Original cold B product")
        checked(b["ready"])
        archived = read(checked(b["archive_provenance"]))
        need(archived["source_ready"] == b["source_ready"] and archived["archive_ready"] == b["ready"]
             and archived["keys"] == case["expected_full_key_count"] and archived["parquet_count"] == 442,
             "Independent B arrived from the complete computed archive")
        for link in archived["hierarchy"]:
            checked(link["source"])
            checked(link["archive"])
        finish[side] = dict(receipt=proc["receipt"], pid=proc["pid"], checker_s=b["checker_wall_s"],
                            archive_s=b["archive_wall_s"], worker_s=proc["elapsed_s"], counts=b["counts"])
    full = counts["cold"] == counts["hot"] == len(blocks) == 63 and set(finish) == {"cold", "hot"}
    timing = {}
    if full:
        keys = [day for block in blocks for day in block["dates"]]
        need(sum(b["keys"] for b in blocks) == case["expected_full_key_count"] == 316 * len(set(keys)) == 316 * len(keys),
             "Each frozen target session has its 316 unique keys")
        ref_states = read(checked(case["ready"]))["states"]
        states = Counter()
        for block in blocks:
            states.update(block["states"])
        need(states == ref_states, "All annual state counts")
        for side, records in side_logs.items():
            first_proc, first = records[0]
            seed = first["cache"]
            total = sum(proc["elapsed_s"] for proc, _ in records)
            failed_b = sum(read(checked(issue["process"])).get("elapsed_s", 0)
                           for label, issue in statuses.items() if label.startswith(f"{native}_b_{side}"))
            timing[side] = dict(first_compute_s=first["native_phase_wall_s"], first_worker_s=first_proc["elapsed_s"],
                built_inside_first_compute=seed.get("actual_builds_inside_first_compute", []),
                cache_bytes=seed.get("written_bytes", 0), cache_export_s=seed.get("export_s", 0),
                cache_atomic_write_s=seed.get("atomic_write_s", 0),
                restart_compute_s=sum(doc["native_phase_wall_s"] for _, doc in records[1:]),
                restart_worker_s=sum(proc["elapsed_s"] for proc, _ in records[1:]),
                restart_cache_proof_s=sum(doc["cache"].get("proof_s", 0) for _, doc in records[1:]),
                restart_cache_read_s=sum(doc["cache"].get("read_s", 0) for _, doc in records[1:]),
                original_b_checker_s=finish[side]["checker_s"], original_b_worker_s=finish[side]["worker_s"],
                physical_archive_s=finish[side]["archive_s"],
                compute_workers_s=total, end_to_end_s=total + finish[side]["worker_s"],
                failed_b_attempt_s=failed_b,
                end_to_end_with_failed_b_attempts_s=total + finish[side]["worker_s"] + failed_b,
                peak_worker_rss_bytes=max(doc["peak_rss"] for _, doc in records))
    return dict(native=native, year=case["calendar_year"], status="FULL_PAIRED_B_PASS" if full else
                ("STOPPED_CHECK_RECEIPTS" if statuses else "IN_PROGRESS"),
                native_run_blocks=counts, fresh_paired_blocks=len(blocks),
                fresh_paired_keys=sum(v["keys"] for v in blocks), matched_tables=7 * len(blocks), phases=phases,
                blocks=blocks, failures=statuses, phase_admission_notes=notes, timings=timing, original_b=finish)


def main():
    name, *dest = sys.argv[1:]
    run = WAVE / name
    need(run.parent == WAVE and run.name.startswith("run_") and run.is_dir(), "Private run path")
    exact = read(SCOPE)
    results = [axis(run, case) for case in exact["cases"]]
    snapshot = pin(checked(exact["old_scope_snapshot"]))
    live = pin(PROJECT / exact["original_summary"]["path"])
    data = dict(scope=pin(SCOPE), old_scope_snapshot=snapshot, current_official_summary=live,
                official_summary_current_matches_frozen=live["sha256"] == exact["original_summary"]["sha256"],
                cases=results, formal_key_credit=0, candidate_enabled=False)
    if dest:
        output = WAVE / dest[0]
        need(output.parent == WAVE and output.suffix == ".json", "Private readback receipt path")
        write(output, data)
    print(wire([dict(native=r["native"], status=r["status"], cold=r["native_run_blocks"]["cold"],
                     hot=r["native_run_blocks"]["hot"], paired=r["fresh_paired_blocks"], tables=r["matched_tables"],
                     b=list(r["original_b"]), timing=r["timings"], failures=list(r["failures"])) for r in results]).decode())


if __name__ == "__main__":
    main()

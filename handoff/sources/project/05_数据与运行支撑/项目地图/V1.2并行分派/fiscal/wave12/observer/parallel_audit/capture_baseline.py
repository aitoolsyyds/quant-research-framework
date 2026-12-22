"""Observe the real fiscal cold preparation and an independent native daily resource baseline."""
from datetime import datetime
import json
from pathlib import Path
from statistics import median
import subprocess
import sys

HOME = Path(__file__).resolve().parent
sys.path.insert(0, str(HOME.parents[1]))
import run_pair as pair

A = pair.A
PARALLEL = pair.HOME.parents[1]
DAY53 = PARALLEL / "daily6/wave9/NEXT_NATIVE_CALL_VERIFIED.json"
DAILY52 = A.FACTOR / "V1.2全量验收/daily6_wave7_52_2023_run_001"
STAGE6 = A.FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"


def projected_path_set(refs):
    return {Path(item["path"]) for item in refs}


def main():
    stage = A.read(pair.STAGING)
    admission = A.read(pair.RUN / "admission.json")
    launch = A.read(pair.RUN / "compute.launch.json")
    assert admission["staged"] == A.pin(pair.STAGING) and launch["pid"] == 75464
    events = pair.read_lines(pair.OUT / "ledger.jsonl")
    committed = [entry for entry in events if entry["event"] == "BUCKET_COMMITTED" and entry["period"] == pair.PERIODS[0]]
    assert [entry["bucket"] for entry in committed[:40]] == list(range(40))
    first_commits = [pair.OUT / "period=201802" / f"bucket={i:02}" / "commit.json" for i in range(40)]
    stamps = [file.stat().st_mtime_ns for file in first_commits]
    intervals = [(b-a) / 1e9 for a, b in zip(stamps, stamps[1:])]
    prep, = (e for e in events if e["event"] == "SHARED_PROVIDER_COMMITTED_IN_MEMORY")
    assert prep["reads"] == 709 and prep["bytes"] == 350760923
    held = pair.resources()
    uptime = subprocess.check_output(["/usr/bin/uptime"], text=True).strip()
    topology = [int(value) for value in subprocess.check_output(
        ["/usr/sbin/sysctl", "-n", "hw.logicalcpu", "hw.perflevel0.logicalcpu", "hw.memsize"], text=True).split()]
    fiscal_live = subprocess.run(["/bin/ps", "-ww", "-p", "75390,75464",
                                 "-o", "pid=,stat=,etime=,time=,%cpu=,rss="], capture_output=True, text=True)

    d53 = A.read(DAY53)
    assert d53["actual_native_exit"] == 0 and d53["production_started"] is False
    daily = A.read(A.checked(d53["authoritative_preflight"]))
    caps = daily["input"]["caps"]
    d53_root = Path(daily["expected_real_board"])
    overlap = projected_path_set(stage["prepared_manifest"]) & projected_path_set(daily["input"]["parts"])
    assert not overlap and len(daily["input"]["parts"]) == 12
    assert not d53_root.is_relative_to(pair.RUN) and not pair.RUN.is_relative_to(d53_root)
    base52 = DAILY52 / "state/attempts/other39-daily6.52.2023"
    previous52 = {}
    for role in ("compute", "check"):
        path = base52 / f"{role}-001/exit.json"
        native = A.read(path)
        assert native["native_exit"] == 0 and native["reason"] is None
        previous52[role] = {"receipt": A.pin(path), "pid": native["adapter_pid"],
                            "native_exit": native["native_exit"],
                            "sampled_peak_group_rss_bytes": native["peak_group_rss_sampled"]}
    d53_predecessors = PARALLEL / "daily6/wave10/launch53.py"
    installed_pair = PARALLEL / "monthly/wave16/PAIR_CONFIGURATION.json"
    source_refs = {
        "fiscal_entry": A.pin(pair.frozen.ADAPTER / "entry.py"),
        "D111_single_batch": A.pin(STAGE6 / "D_财报162前两月统一批次准备_v111/batch.py"),
        "D109_bucket_writer": A.pin(STAGE6 / "D_财报162首201001月统一生产准备_v109/unified_month.py"),
        "D92_exact_reader": A.pin(STAGE6 / "D_财报28完整月池演算准备_v92/runner.py"),
        "D93_budget": A.pin(STAGE6 / "D_财报28完整月池原生执行包装_v93/run_buckets.py"),
        "D60_shared_loader": A.pin(STAGE6 / "D_财报原生版本证据修复_v60/runner.py"),
        "wave12_launcher": A.pin(pair.CODE),
        "daily53_launcher_order_and_state": A.pin(d53_predecessors),
        "prior_daily_monthly_same_description_template": A.pin(installed_pair),
    }
    peak_bound = stage["caps"]["rss_bytes"] + caps["rss_bytes"]
    prod_bytes = stage["caps"]["output_bytes"] + caps["output_bytes"]
    reserve = max(stage["caps"]["disk_reserve_bytes"], caps["min_free_disk_bytes"])
    result = {
        "at": A.now(), "status": "PASS_LIVE_SOURCE_AND_RESOURCE_READBACK",
        "scope": pair.SCOPE, "live_machine": held | {"logical_cpu": topology[0], "performance_cpu": topology[1],
            "physical_ram_bytes": topology[2], "uptime": uptime, "processes": fiscal_live.stdout.splitlines()},
        "fiscal_preparation_actual": prep, "fiscal_launcher": A.pin(pair.RUN / "compute.launch.json"),
        "fiscal_single_process_limits": stage["caps"],
        "fiscal_serial_commit_observation": {"month": "201802", "same_attempt": pair.SCOPE, "buckets": [0, 39],
            "first_and_last_witness": [A.pin(first_commits[0]), A.pin(first_commits[-1])],
            "sample_size": len(intervals), "median_s": round(median(intervals), 4),
            "min_s": round(min(intervals), 4), "max_s": round(max(intervals), 4),
            "first_write_seconds_since_compute_launch": round(stamps[0] / 1e9 - datetime.fromisoformat(launch["at"]).timestamp(), 4),
            "clock_definition": "commit.json mtime written before atomic directory publication; adjacent differences"},
        "daily53": {"board": str(d53_root), "state": str(d53_root/"state"),
            "sqlite": str(d53_root/"state/pipeline.sqlite3"), "private_lock": str(d53_root/"state/scheduler.lock"),
            "outputs": str(d53_root/"outputs/real_first"), "cached_inputs": len(daily["input"]["parts"]),
            "logical_input_bytes": daily["input"]["logical_input_bytes"], "caps": caps,
            "prepared_input_path_intersection": [], "native_preflight": A.pin(DAY53),
            "requires_terminal_of_this_fiscal_attempt": True},
        "daily52_actual_previous": previous52,
        "operator_admissions": {"cold_fiscal_plus_daily_compute_worker_cap_bytes": peak_bound,
            "worker_declared_threads_sum": stage["caps"]["threads"] + caps["threads"],
            "combined_output_cap_bytes": prod_bytes, "shared_volume_free_allowance_bytes": reserve + prod_bytes,
            "extra_margin_required_for_parents_oracle_and_transient_io": True,
            "combined_real_run_executed": False,
            "second_original_fiscal_scan_files": 2 * prep["reads"],
            "second_original_fiscal_scan_bytes": 2 * prep["bytes"],
            "two_original_fiscal_worker_cap_bytes": 2 * stage["caps"]["rss_bytes"]},
        "sources": source_refs,
    }
    dest = HOME / "LIVE_RESOURCE_AND_BOUNDARIES.json"
    A.save(dest, result)
    print(json.dumps(A.pin(dest), ensure_ascii=False))


if __name__ == "__main__":
    main()

"""Recheck two historical pilot scopes under actual fresh waits after batch-001."""

import ast
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import supervise_b_only as original
from audit44 import HERE, exact, load, need, pin
from read_only_b_pilot import BATCH_PIN, PILOTS
from supervise_b_only import PRESSURE, STATUS_CHECK_SECONDS, now, pressure, save


SOURCE = HERE / "supervise_b_only.py"
SOURCE_PIN = "c1787654b3de5fe92911b4888145c2780520132a1c2a27ebd933677e223e4855"
prior = HERE / "batch-001"
new = HERE / "batch-002"
previous_run_pin = "8504bc17cc57e266717aa16a31853e2b7b18af3c35612e361a38fabc62815182"


def await_previous():
    until = time.monotonic() + 2400
    prior_run, observed = load(prior / "RUN.json")
    need(prior_run["sha256"] == previous_run_pin, "BATCH_002_EXACT_PREVIOUS_ACTUAL_RUN")
    print(json.dumps({"status": "WAITING_FOR_ACTUAL_BATCH001_CHILD_WAITS", "pid": os.getpid(), "previous_run": prior_run},
                     ensure_ascii=False), flush=True)
    while not (prior / "RESULT.json").is_file():
        if time.monotonic() >= until:
            raise ValueError("BATCH001_ACTUAL_RESULT_MISSING_AFTER_BOUND")
        time.sleep(min(3, until-time.monotonic()))
    result_ref, result = load(prior / "RESULT.json")
    need(result["run"] == prior_run and result["status"] in
         ("PRIVATE_B_ONLY_ALL_30_PASSED", "PRIVATE_B_ONLY_PARTIAL_RESULTS_PRESERVED"), "BATCH001_TERMINAL_OWNER_CHANGED")
    for failure in result["failures"]:
        need(not exact(failure)["stop_lane"], "BATCH001_SAFETY_STOP_PRESERVED")
    need(not result["common_pressure_stopped"] and not any("error" in lane for lane in result["lanes"]), "BATCH001_SAFETY_STOP_PRESERVED")
    need(pressure() == PRESSURE, "BATCH002_HOST_PRESSURE_BEFORE_START")
    need(observed["pid"] > 1, "BATCH001_ORIGINAL_SUPERVISOR_ID_MISSING")
    return result_ref


def pilot_worker():
    need(pin(SOURCE)["sha256"] == SOURCE_PIN, "BATCH002_CHECK_SUPERVISOR_SOURCE_DRIFT")
    source = SOURCE.read_text()
    node = next(x for x in ast.parse(source).body if isinstance(x, ast.FunctionDef) and x.name == "b_member")
    method = ast.get_source_segment(source, node)
    old = '               "--sealed-batch", str(native)]'
    need(method.count(old) == 1, "BATCH002_ONLY_FIXED_PILOT_ARGS_REBOUND")
    namespace = vars(original).copy()
    exec(compile(method.replace(old, '               str(native)]'), str(SOURCE), "exec"), namespace)
    return namespace["b_member"]


def run():
    previous = await_previous()
    audit, data = load(HERE / "AUDIT44.json")
    need(audit["sha256"] == BATCH_PIN, "BATCH002_SOURCE_A_STILL_PINNED")
    rows = [r for r in data["ready_for_b"] if r["native"] in PILOTS]
    need(len(rows) == 2, "BATCH002_EXACT_TWO_PILOT_MEMBERS")
    worker = pilot_worker()
    new.mkdir()
    initial = save(new / "RUN.json", {"status": "PRIVATE_READ_ONLY_TWO_PILOTS", "pid": os.getpid(), "at": now(),
                    "queue": [[r["native"]] for r in rows], "audit": audit, "batch001_result": previous,
                    "production_started": False, "production_lock_opened": False, "formal_write": False})
    folders = [new / f"lane-{n}" for n in range(1, len(rows)+1)]
    for folder in folders:
        folder.mkdir()
    print(json.dumps({"pid": os.getpid(), "run": initial}, ensure_ascii=False), flush=True)
    halted = threading.Event()
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(rows)) as pool:
        futures = [pool.submit(worker, folder, row, halted) for folder, row in zip(folders, rows, strict=True)]
        while any(not future.done() for future in futures):
            try:
                if pressure() != PRESSURE:
                    halted.set()
            except (OSError, ValueError, subprocess.SubprocessError):
                halted.set()
            concurrent.futures.wait(futures, timeout=STATUS_CHECK_SECONDS)
        receipts = [f.result()[0] for f in futures]
    ok = [r for r in receipts if Path(r["path"]).name == "RECEIPT.json"]
    passed = [exact(r) for r in ok]
    value = {"status": "PRIVATE_B_ONLY_BOTH_PILOTS_REPLAY_PASSED" if len(ok)==2 else "PRIVATE_B_ONLY_PARTIAL_RESULTS_PRESERVED",
             "scope": "tech265.44.2010", "run": initial, "batch001_result": previous, "finished_at": now(),
             "new_passed": {"security_years": len(ok), "keys": sum(x["keys"] for x in passed),
                            "frozen_samples": sum(x["samples"] for x in passed)},
             "receipts": ok, "failures": [r for r in receipts if r not in ok], "common_pressure_stopped": halted.is_set(),
             "formal_credit": 0, "formal_whole_bucket_ready": False}
    print(json.dumps(save(new / "RESULT.json", value), ensure_ascii=False), flush=True)
    return 0 if len(ok) == 2 else 2


if __name__ == "__main__":
    need(sys.argv[1:] == ["follow-batch-001"], "EXACT_B002_PRIVATE_CONTINUATION")
    raise SystemExit(run())

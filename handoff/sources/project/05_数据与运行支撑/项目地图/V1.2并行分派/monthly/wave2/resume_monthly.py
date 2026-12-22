"""Run one unowned annual MONTH61 scope in a fresh local native state."""
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
from zoneinfo import ZoneInfo
from datetime import datetime

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
FACTORS = ROOT / "因子研究与量化选股"
HIST = FACTORS / "Goal接手推进_2026-12-03"
PIPE = FACTORS / "本地自动流水线_2026-12-03"
LEGACY = HIST / "month61_remaining_native"
LANE = HIST / "month61_fresh571_parallel_v1"
GC = HIST / "month61_gc_execution_v1"
CTL = FACTORS / "中控/新中控接手_2026-12-01"
EVENTS = CTL / "验收记录.jsonl"
PROGRESS = CTL / "阶段进度百分比_当前.json"
LOCK = HERE.parents[1] / "v12-heavy.lock"
NATIVE = PIPE / "tech265_capacity_native_run_v1/run_once.py"
SCOPE = "month61.34.2025"


def need(test, message):
    if not test:
        raise RuntimeError(message)


def doc(path):
    return json.loads(path.read_bytes())


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")


def pin(path):
    with path.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha}


def checked(ref):
    path = Path(ref["path"])
    actual = pin(path)
    need(actual["sha256"] == ref["sha256"] and ("bytes" not in ref or actual["bytes"] == ref["bytes"]),
         f"Frozen input drift {path}")
    return path


def historical_paths(scope):
    return (
        HERE.parent / scope,
        LEGACY / "runs" / scope,
        LEGACY / "native_state/attempts" / scope,
        LEGACY / f"{scope}.native_run",
        GC / "native_runs" / scope,
        GC / "verified" / f"{scope}.json",
        HIST / "month61_gc_posting_v2/accepted" / f"{scope}.json",
    )


def reconcile(scope, inventory):
    rows = {f'month61.{r["bucket"]:02}.{r["year"]}': r for r in inventory["rows"]}
    initial = {s for s, r in rows.items() if r["official_receipts"]}
    appended = set()
    ledger_before = pin(EVENTS)
    progress_before = pin(PROGRESS)
    for line in EVENTS.read_bytes().splitlines():
        event = json.loads(line)
        slots = set()
        for key in (event.get("slots") or []) + [event.get("task_id"), event.get("bucket_year")]:
            if isinstance(key, str):
                key = "month61." + key.replace("_", ".") if re.fullmatch(r"\d{2}_20\d\d", key) else key
                if re.fullmatch(r"month61\.\d{2}\.20\d\d", key):
                    slots.add(key)
        need(not (slots & appended), "Duplicate annual posting")
        appended.update(slots)
    axis = doc(PROGRESS)["MONTH61_formal_axis_current"]
    need(pin(EVENTS) == ledger_before and pin(PROGRESS) == progress_before, "Ledger changed during reads")
    accepted = initial | appended
    need(not (initial & appended) and accepted <= rows.keys(), "Scope reconciliation failed")
    need((len(accepted), sum(rows[s]["keys"] for s in accepted)) ==
         (axis["accepted_bucket_years"], axis["accepted_keys"]), "Formal numerator mismatch")
    need((len(rows), sum(r["keys"] for r in rows.values())) ==
         (axis["total_bucket_years"], axis["total_keys"]), "Formal denominator mismatch")
    need(scope not in accepted, "Already posted")
    return rows[scope], {
        "axis": axis, "legacy_inventory_accepted": len(initial), "ledger_additions": len(appended),
        "accepted_scopes": sorted(accepted), "events": ledger_before, "progress": progress_before,
    }


def ownership(scope):
    bucket = int(scope.split(".")[1])
    audit = HIST / "month61_remaining_failure_audit_20261204_v2/AUDIT.json"
    result_file = LANE / "lane_results/lane0.json"
    deferred, = (x for x in doc(result_file) if x["bucket"] == bucket)
    stopped = doc(checked(deferred["receipt"]))
    need(deferred["status"] == "BUCKET_RESOURCE_STOP_PRESERVED_OTHER_BUCKETS_INDEPENDENT"
         and stopped["status"] == "PARTIAL_STOPPED_FOR_REVIEW"
         and scope in doc(audit)["resource_bucket_deferred_unattempted"]
         and scope not in stopped["completed"] + stopped["failed"], "Bucket was not released")
    need(not any(p.exists() for p in historical_paths(scope)), "Historical output or attempt exists")
    inventory = subprocess.check_output(["ps", "-ww", "-axo", "pid,ppid,pgid,stat,command"], text=True)
    workers = [line.strip() for line in inventory.splitlines()
               if line.split(maxsplit=4)[4].startswith("/Library/Frameworks/Python.framework/")
               and ("month61" in line or "monthly/resume_monthly.py" in line)]
    others = [line for line in workers if int(line.split()[0]) != os.getpid()]
    need(not any(scope in line or re.search(r"\b34\.2025\b", line) for line in others),
         "Target still appears in a live process")
    old_live = [line for line in others if str(HIST) in line]
    need(all(line.split()[3].startswith("T") for line in old_live), "Old monthly worker active")
    return {
        "legacy_bucket_lease": str(LANE / f"bucket_leases/bucket_{bucket:02}.lock"),
        "earlier_stop": deferred["receipt"], "historical_audit": pin(audit),
        "lane_result": pin(result_file), "live_stopped_monthly_processes": old_live,
        "unoccupied_historical_paths": [str(x) for x in historical_paths(scope)],
    }


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


def prepare(run, scope, ownership_evidence, *, persist):
    old_node_path = LEGACY / f"{scope}.native_plan.json"
    item, = (job for job in doc(GC / "NODE_MANIFEST.json")["jobs"] if job["scope"] == scope)
    gc_node = doc(checked(item["node"]))
    need(gc_node["mode"] == "fresh" and gc_node["attempt"] == 1
         and checked(gc_node["runtime_binding"]["original_node"]) == old_node_path, "Frozen scope mismatch")
    old = doc(old_node_path)
    for ref in old["code_pins"] + old["task"]["inputs"]:
        checked(ref)
    settings = doc(checked(old["execution_scope"]))
    inventory_path = checked(settings["inventory"])
    row, baseline = reconcile(scope, doc(inventory_path))
    need(row["keys"] == item["keys"] and not row["overlay_keys"]
         and row["route"] == "WAIT_B101_EXPECTATION_AND_ADOPTION", "Annual axis mismatch")
    for ref in settings["code"].values():
        checked(ref)
    code_release = doc(GC / "CODE_RELEASE.json")
    src = LEGACY / "entry.py"
    lifecycle = HIST / "month61_22_2014_lifecycle_candidate_v1/lifecycle.py"
    for p in [src, lifecycle, NATIVE, lifecycle.with_name("SOURCE_EVIDENCE.json")]:
        ref, = (r for r in code_release["pins"] if r["path"] == str(p))
        checked(ref)

    # Run the byte-pinned original entry under a new __file__. Its native path selectors
    # then address the owned node, the owned scheduler receipts and the owned output.
    adapter = HERE / "isolated_entry.py"
    task = old["task"] | {
        "cwd": str(run), "outputs": [str(run / "runs" / scope)],
        "command": old["task"]["command"][:3] + [str(adapter), str(run), "compute", scope],
        "check_command": old["task"]["check_command"][:3] + [str(adapter), str(run), "check", scope],
    }
    sys.path.insert(0, str(PIPE / "scheduler_v2"))
    from contracts import digest

    binding = {
        "frozen_original_node": pin(old_node_path), "task": task, "adapter": pin(adapter),
        "frozen_entry": pin(src), "lifecycle": pin(lifecycle),
        "frozen_code_release": pin(GC / "CODE_RELEASE.json"),
    }
    node = old | {"task": task, "identity": digest(binding), "isolated_binding": binding}
    prelaunch = {
        "scope": scope, "key_count": row["keys"], "sample_count": row["source_expectation_keys"],
        "full_key_sha256": row["full_key_sha256"], "sample_key_sha256": row["source_expectation_keys_sha256"],
        "inventory": pin(inventory_path), "baseline": baseline, "ownership": ownership_evidence,
        "disk_free_bytes": shutil.disk_usage(HERE).free, "local_time": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "frozen_scope_policy": old["execution_scope"], "input_pins": old["task"]["inputs"],
        "data_use": "Frozen local research inputs, on-device only", "network_used": False,
    }
    if persist:
        save(run / f"{scope}.native_plan.json", node)
        save(run / "PRELAUNCH.json", prelaunch)
    return node, row, prelaunch


def execute(run, scope, heavy_fd, owner):
    run.mkdir()
    (run / "scratch").mkdir()
    os.environ["TMPDIR"] = str(run / "scratch")
    node, row, _ = prepare(run, scope, owner, persist=True)
    native = module("_frozen_standalone_native", NATIVE)
    native.ID = scope
    native.ATTEMPT = 1
    native.HERE = run
    local_state = run / "native_state"
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, native.stop)
    native.phase(local_state, node, "compute", heavy_fd)
    receipt = native.phase(local_state, node, "check", heavy_fd)
    output_identity = native.checked_receipt(receipt, node)
    actual = doc(receipt)
    expected = {
        "structure": {"mode": "full", "checked": row["keys"], "expected": row["keys"], "differences": 0},
        "numeric": {"mode": "prespecified_sample", "checked": row["source_expectation_keys"],
                    "expected": row["source_expectation_keys"], "differences": 0},
    }
    need(actual["observed"]["counts"] == expected, "Frozen coverage mismatch")
    scope_metadata = actual["scope"]
    need(scope_metadata["full_key_sha256"] == row["full_key_sha256"]
         and scope_metadata["sample_key_sha256"] == row["source_expectation_keys_sha256"]
         and actual["comparison"]["abs"] == 1e-12 and actual["comparison"]["rel"] == 1e-10,
         "Frozen key or tolerance mismatch")
    for ref in actual["observed"]["pins"] + actual["artifacts"]:
        checked(ref)
    save(run / "VERIFIED.json", {
        "scope": scope, "status": "NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_PASSED",
        "counts": expected, "comparison": actual["comparison"], "receipt": pin(receipt),
        "output_identity": output_identity, "formal_credit_pending_controller": True,
        "native_exits": [0, 0], "old_outputs_untouched": not any(p.exists() for p in historical_paths(scope)),
        "ledger_unchanged": all(pin(p) == doc(run / "PRELAUNCH.json")["baseline"][k]
                               for p, k in [(EVENTS, "events"), (PROGRESS, "progress")]),
    })


def main():
    need(len(sys.argv) == 2 and sys.argv[1] in {"preflight", "run"}, "Use preflight or run")
    bucket_lock = LANE / "bucket_leases/bucket_34.lock"
    need(bucket_lock.is_file(), "Legacy lease missing")
    with bucket_lock.open("rb") as bucket:
        fcntl.flock(bucket, fcntl.LOCK_EX | fcntl.LOCK_NB)
        evidence = ownership(SCOPE)
        if sys.argv[1] == "preflight":
            _, _, proof = prepare(HERE / SCOPE, SCOPE, evidence, persist=False)
            print(json.dumps({k: v for k, v in proof.items() if k not in {"baseline", "ownership", "input_pins"}}, ensure_ascii=False))
            return
        with LOCK.open("a") as heavy:
            print("Waiting for the shared production flock", flush=True)
            deadline = time.monotonic() + 900
            while True:
                try:
                    fcntl.flock(heavy, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Shared heavy lock still owned after 900s") from None
                    time.sleep(3)
            evidence = ownership(SCOPE)
            need(os.fstat(heavy.fileno()).st_ino == LOCK.stat().st_ino, "Shared lock inode replaced")
            print("Shared production flock acquired", flush=True)
            execute(HERE / SCOPE, SCOPE, heavy.fileno(), evidence)


if __name__ == "__main__":
    main()

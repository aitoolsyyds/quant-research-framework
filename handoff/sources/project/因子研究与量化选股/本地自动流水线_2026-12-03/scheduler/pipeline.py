"""Local scheduler for registered calculation and correctness-check commands."""

import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

from contracts import (STAGE, MIB, ContractError, bounded, check_pin, control, declared_pin,
                       digest, encoded, header, load_plan, path_of, require)
from processes import group_rss, memory_available, output_size, process_identity, spawn, target_disk
import state


TRANSIENT_EXIT = 75
POLL_SECONDS = 0.15


def print_json(value):
    print(json.dumps(value, ensure_ascii=False, sort_keys=True), flush=True)


def output_identity(outputs, payload_cap):
    """Bind storage metadata and, for scheduler-owned outputs, bounded content bytes."""
    files = 0
    total = 0
    checksum = sha256()
    for root in outputs:
        require(root.exists(), f"DECLARED_OUTPUT_MISSING {root}")
        for location, dirs, names in (os.walk(root, followlinks=False) if root.is_dir() else
                                      [(str(root.parent), [], [root.name])]):
            dirs.sort()
            for name in sorted([*dirs, *names]):
                path = Path(location) / name
                require("dependency_windows" not in name, "PROHIBITED_DEPENDENCY")
                require(not path.is_symlink(), f"OUTPUT_SYMLINK {path}")
                if path.is_dir():
                    continue
                require(path.is_file(), f"OUTPUT_NONREGULAR {path}")
                info = path.stat()
                files += 1
                require(files <= 100_000, "OUTPUT_INVENTORY_LIMIT")
                metadata = [str(path), info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]
                checksum.update(encoded(metadata))
                if payload_cap is not None:
                    total += info.st_size
                    require(total <= payload_cap, "CACHED_OUTPUT_PAYLOAD_READ_CAP")
                    with path.open("rb") as stream:
                        remaining = info.st_size
                        while remaining:
                            chunk = stream.read(min(remaining, MIB))
                            require(chunk, f"OUTPUT_TRUNCATED_DURING_VERIFY {path}")
                            checksum.update(chunk)
                            remaining -= len(chunk)
                        require(not stream.read(1), f"OUTPUT_GREW_DURING_VERIFY {path}")
                        observed = os.fstat(stream.fileno())
                    require(metadata[1:] == [observed.st_dev, observed.st_ino, observed.st_size,
                                             observed.st_mtime_ns, observed.st_ctime_ns],
                            f"OUTPUT_CHANGED_DURING_VERIFY {path}")
    return {"files": files, "payload_bytes": total, "sha256": checksum.hexdigest()}


def checked_receipt(path, node):
    raw = bounded(path_of(str(path)), MIB)
    receipt = json.loads(raw)
    task = node["task"]
    require(receipt.get("schema_version") == 1 and receipt.get("task_id") == task["id"]
            and receipt.get("task_identity") == node["identity"] and receipt.get("status") == "passed"
            and receipt.get("complete") is True, "CHECK_RECEIPT_IDENTITY_OR_COMPLETENESS")
    scope = receipt["scope"]
    metadata = (task["resume_policy"] == "reuse_only" and scope.get("kind") in
                {"output_qualification", "fixed_reference", "finite_reference"}
                and receipt["comparison"].get("kind") == "artifact identity, scope and accepted comparison evidence")
    require(scope.get("stage", receipt.get("stage") if metadata else None) == STAGE
            and scope.get("efficacy_authorized", receipt.get("efficacy_authorized") if metadata else None) is False
            and scope.get("family", task["family"] if metadata else None) == task["family"],
            "CHECK_SCOPE_MISSING_OR_WRONG")
    observed = receipt["observed"]
    require(isinstance(observed["versions"], dict) and bool(observed["versions"])
            and isinstance(observed["pins"], list) and bool(observed["pins"]), "CHECK_OBSERVED_INCOMPLETE")
    counts = observed["counts"]
    if metadata:
        require(isinstance(counts, dict) and bool(counts) and
                all(type(value) is int and value >= 0 for value in counts.values()), "METADATA_COUNTS")
    else:
        for kind, mode in (("structure", "full"), ("numeric", "prespecified_sample")):
            report = counts[kind]
            require(report["mode"] == mode and all(type(report[x]) is int for x in ("checked", "expected", "differences"))
                    and report["checked"] == report["expected"] > 0 and report["differences"] == 0, "CHECK_COVERAGE_OR_DIFF")
    observed_paths = {}
    for pin in observed["pins"]:
        evidence = declared_pin(pin)
        require(evidence not in observed_paths, f"DUPLICATE_OBSERVED_PIN {evidence}")
        observed_paths[evidence] = pin["sha256"]
    comparison = receipt["comparison"]
    require(comparison["mode"] in {"exact", "tolerance"} and comparison["passed"] is True,
            "CHECK_COMPARISON_FAILED")
    require(isinstance(receipt["limitations"], list) and all(isinstance(x, str) for x in receipt["limitations"]),
            "CHECK_LIMITATIONS_MISSING")
    outputs = [path_of(p) for p in task["outputs"]]
    artifacts = receipt["artifacts"]
    require(isinstance(artifacts, list) and bool(artifacts), "CHECK_ARTIFACTS_MISSING")
    actual = set()
    for pin in artifacts:
        evidence = check_pin(pin)
        require(evidence not in actual and observed_paths.get(evidence) == pin["sha256"],
                f"UNOBSERVED_OR_DUPLICATE_ARTIFACT {evidence}")
        actual.add(evidence)
        require(any((root.is_file() and evidence == root) or (root.is_dir() and evidence.is_relative_to(root))
                    for root in outputs), f"CHECK_ARTIFACT_OUTSIDE_OUTPUTS {evidence}")
    for root in outputs:
        require(any(p == root or (root.is_dir() and p.is_relative_to(root)) for p in actual),
                f"DECLARED_OUTPUT_UNVERIFIED {root}")
    # Keep the validator decision and the committed output manifest in the reuse fingerprint.
    cap = None if task["resume_policy"] == "reuse_only" else node["work_resource"]["output_bytes"]
    return digest({"identity": node["identity"], "receipt_sha256": sha256(raw).hexdigest(),
                   "output_manifest_pins": artifacts, "payload_inventory": output_identity(outputs, cap)})


def recheck_inputs(node, phase):
    entry = node[phase]
    for ref in node["task"]["inputs"]:
        check_pin(ref)
    if entry is not None:
        executable = entry["argv_prefix"][0]
        for ref in entry["pins"]:
            check_pin(ref, executable=ref["path"] == executable, limit=64*MIB)


def reconcile(db):
    live = group_rss()
    for task_id, row in state.records(db).items():
        if row["state"] not in {"running", "checking"}:
            continue
        pgid, pid = row["pgid"], row["pid"]
        identity = process_identity(pid) if pid is not None else None
        if pgid is not None and (identity == (pgid, row["start_identity"]) or (pgid in live and identity is None)):
            reason = "LIVE_OWNED_WORKER" if identity == (pgid, row["start_identity"]) else "LIVE_GROUP_IDENTITY_UNVERIFIED"
            raise ContractError(f"{reason} {task_id} {pid} {pgid}")
        state.update(db, task_id, "interrupted", "UNSETTLED_ATTEMPT_NO_LIVE_ORIGINAL_PROCESS",
                     pid=None, pgid=None, start_identity=None)


def initial_state(db, plan, root, resume):
    reconcile(db)
    state.register(db, plan)
    for task_id, row in state.records(db).items():
        if row["state"] not in state.SUCCESS:
            continue
        try:
            node = plan[task_id]
            recheck_inputs(node, "compute")
            recheck_inputs(node, "check")
            directory = root / "attempts" / task_id / f'check-{row["check_attempts"]:03d}'
            require(Path(row["receipt"]) == directory / "receipt.json", "STORED_RECEIPT_ROOT")
            require(checked_receipt(Path(row["receipt"]), node) == row["result_identity"], "STORED_RESULT_DRIFT")
        except (ContractError, TypeError, ValueError, KeyError, OSError) as exc:
            state.update(db, task_id, "blocked", f"REUSE_EVIDENCE_DRIFT {exc}", receipt=None, result_identity=None)
    for task_id, row in state.records(db).items():
        if row["state"] == "blocked" and row["reason"].startswith(("WAITING_DEPENDENCY", "RESOURCE_UNAVAILABLE")):
            state.update(db, task_id, "pending")
        elif resume and row["state"] in {"paused", "interrupted"}:
            state.update(db, task_id, "pending")
    if resume:
        state.set_pause(db, False)
    mark_stale_dependencies(db, plan)
    # Archived reuse depends on the registered checker revalidating its bounded read set, which
    # can include payloads outside the declared output-control directory.
    for task_id, row in state.records(db).items():
        if row["state"] == "reused":
            state.update(db, task_id, "pending", phase="check")


def mark_stale_dependencies(db, plan):
    """Invalidate completed dependants once a prerequisite's drift or failure is known."""
    rows = state.records(db)
    stopped = {"failed", "blocked", "paused", "interrupted"}
    for task_id, node in plan.items():
        dependencies = node["task"]["dependencies"]
        if rows[task_id]["state"] in state.SUCCESS and any(rows[d]["state"] in stopped for d in dependencies):
            state.update(db, task_id, "blocked", "PREREQUISITE_EVIDENCE_DRIFT", receipt=None, result_identity=None)
            rows[task_id]["state"] = "blocked"


def verified_tasks(rows, plan):
    verified = set()
    for task_id, node in plan.items():
        if rows[task_id]["state"] in state.SUCCESS and set(node["task"]["dependencies"]) <= verified:
            verified.add(task_id)
    return verified


def work_mode(row, task, phase):
    mode = task["resume_policy"]
    paths = [path_of(path) for path in task["outputs"]]
    if phase == "check":
        require(all(path.exists() for path in paths), "DECLARED_OUTPUT_MISSING_BEFORE_CHECK")
        if mode == "reuse_only":
            return "reuse"
        require(row["calculated"], "CHECK_REQUIRES_SETTLED_COMPUTE")
        return row["mode"]
    if any(path.exists() for path in paths):
        require(mode == "checkpoint" and row["compute_attempts"] > 0, "EXISTING_OUTPUT_REQUIRES_ADOPTION_OR_OWNED_CHECKPOINT")
        return "checkpoint"
    return "checkpoint" if mode == "checkpoint" and row["compute_attempts"] > 0 else "fresh"


def admission(active, resource, policy, paths):
    lane = resource["lane"]
    if sum(worker.resource["lane"] == lane for worker in active.values()) >= policy[f"{lane}_slots"]:
        return "LANE_FULL"
    resident_budget = resource["rss_bytes"] + sum(w.resource["rss_bytes"] for w in active.values())
    if resident_budget > policy["memory_budget_bytes"] or resident_budget > memory_available():
        return "MEMORY_RESERVATION"
    disk = policy["min_free_disk_bytes"] + resource["output_bytes"] + sum(
        w.resource["output_bytes"] for w in active.values())
    if min(target_disk(path) for path in paths) < disk:
        return "DISK_RESERVATION"
    return None


def attempt_end(db, node, worker, *, code=None, reason=None, next_state=None):
    task = node["task"]
    task_id, phase = worker.task_id, worker.phase
    record = {"pid": worker.pid, "phase": phase, "mode": worker.mode, "native_exit": code,
              "peak_group_rss_sampled": worker.peak_rss, "log_written_bytes": worker.log_written,
              "log_discarded_bytes": worker.log_dropped, "reason": reason}
    state.atomic_json(worker.directory / "exit.json", record)
    fields = {"pid": None, "pgid": None, "start_identity": None}
    if next_state is not None:
        state.update(db, task_id, next_state, reason, **fields)
    elif code == 0 and reason is None and phase == "compute":
        state.update(db, task_id, "pending", phase="check", calculated=1, **fields)
    elif code == 0 and reason is None:
        try:
            result_identity = checked_receipt(worker.receipt, node)
        except (ContractError, KeyError, TypeError, ValueError, OSError) as exc:
            state.update(db, task_id, "failed", f"INVALID_CHECK_RECEIPT {exc}", **fields)
        else:
            state.update(db, task_id, "reused" if worker.mode == "reuse" else "passed",
                         receipt=str(worker.receipt), result_identity=result_identity, **fields)
    else:
        row = state.records(db)[task_id]
        no_outputs = not any(Path(path).exists() for path in task["outputs"])
        retry = (code == TRANSIENT_EXIT and reason is None and phase == "compute"
                 and row["compute_attempts"] < task["max_attempts"]
                 and (no_outputs or task["resume_policy"] == "checkpoint"))
        state.update(db, task_id, "pending" if retry else "failed",
                     reason or f"{phase.upper()}_EXIT_{code}", **fields)
    worker.process.stdout.close()


def progress_workers(db, active, plan, root, disk_floor, *, stopping=None):
    groups = group_rss() if active else {}
    for task_id, worker in list(active.items()):
        node = plan[task_id]
        worker.drain()
        worker.last_rss = groups.get(worker.pid, 0)
        worker.peak_rss = max(worker.peak_rss, worker.last_rss)
        reason = None
        try:
            if worker.peak_rss > worker.resource["rss_bytes"]:
                reason = "WORKER_GROUP_RSS_CAP"
            elif time.monotonic() > worker.deadline and worker.process.poll() is None:
                reason = "WORKER_TIMEOUT"
            elif not stopping:
                paths = [path_of(p) for p in node["task"]["outputs"]]
                if min(target_disk(path) for path in [root, *paths]) < disk_floor:
                    reason = "WORKER_DISK_RESERVE"
                paths = paths if worker.phase == "compute" else [worker.directory]
                if output_size(paths, worker.resource["output_bytes"]) > worker.resource["output_bytes"]:
                    reason = reason or "WORKER_OUTPUT_CAP"
        except (ContractError, OSError) as exc:
            reason = f"OUTPUT_MEASUREMENT_ERROR {exc}"
        code = worker.process.poll()
        if stopping or reason:
            # In-flight attempts are halted without passing or removing their committed checkpoints.
            worker.stop()
            attempt_end(db, node, worker, code=worker.process.returncode, reason=reason or "OPERATOR_STOP",
                        next_state=stopping)
        elif code is not None:
            if worker.pid in group_rss():
                worker.stop()
                reason = "WORKER_EXIT_LEFT_PROCESS_GROUP_MEMBER"
            worker.drain(final=True)
            attempt_end(db, node, worker, code=code, reason=reason)
        else:
            continue
        del active[task_id]


def resource_snapshot(active, root, policy):
    return {
        "production_active": sum(w.resource["lane"] == "production" for w in active.values()),
        "production_slots": policy["production_slots"],
        "comparison_active": sum(w.resource["lane"] == "comparison" for w in active.values()),
        "comparison_slots": policy["comparison_slots"],
        "reserved_rss_bytes": sum(w.resource["rss_bytes"] for w in active.values()),
        "observed_group_rss_bytes": sum(w.last_rss for w in active.values()),
        "observed_at": state.now(), "memory_budget_bytes": policy["memory_budget_bytes"],
        "reserved_output_bytes": sum(w.resource["output_bytes"] for w in active.values()),
        "state_volume_free_disk_bytes": target_disk(root), "min_free_disk_bytes": policy["min_free_disk_bytes"],
    }


def execute(db, root, policy, plan, lock_fd, resume, versions):
    if not resume and state.is_paused(db):
        print_json(state.snapshot(db, root, versions=versions, resources=resource_snapshot({}, root, policy)))
        return 3
    initial_state(db, plan, root, resume)
    active = {}
    stop = False
    disk_floor = policy["min_free_disk_bytes"]
    last_resource_at = 0
    resource_report = None

    def interrupt(_sig, _frame):
        nonlocal stop
        stop = True

    old_signals = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        while True:
            paused = state.is_paused(db)
            if stop or paused:
                progress_workers(db, active, plan, root, disk_floor, stopping="interrupted" if stop else "paused")
                print_json(state.snapshot(db, root, versions=versions, resources=resource_snapshot(active, root, policy)))
                return 130 if stop else 3
            progress_workers(db, active, plan, root, disk_floor)
            mark_stale_dependencies(db, plan)
            rows = state.records(db)
            verified = verified_tasks(rows, plan)
            waiting = {}
            for task_id, node in plan.items():
                row, task = rows[task_id], node["task"]
                if row["state"] != "pending":
                    continue
                phase = row["phase"]
                resource = node["work_resource" if phase == "compute" else "check_resource"]
                if not set(task["dependencies"]) <= verified:
                    waiting[task_id] = "WAITING_DEPENDENCY"
                    continue
                if row[f"{phase}_attempts"] >= task["max_attempts"] and task["resume_policy"] != "reuse_only":
                    state.update(db, task_id, "blocked", f"{phase.upper()}_ATTEMPT_CAP")
                    continue
                try:
                    mode = work_mode(row, task, phase)
                    denied = admission(active, resource, policy, [root, *(Path(p) for p in task["outputs"])])
                    if denied:
                        waiting[task_id] = f"RESOURCE_UNAVAILABLE {denied}"
                        continue
                    recheck_inputs(node, phase)
                except (ContractError, OSError) as exc:
                    state.update(db, task_id, "blocked", str(exc))
                    continue
                attempt = state.claim(db, task_id, phase, mode)
                if attempt is None or stop:
                    if attempt is not None:
                        state.update(db, task_id, "interrupted", "INTERRUPTED_BEFORE_SPAWN")
                    break
                try:
                    worker = spawn(task, node["identity"], phase, mode, attempt, resource, root, lock_fd,
                                   policy.get("log_bytes", MIB))
                except (ContractError, OSError) as exc:
                    state.update(db, task_id, "failed", f"SPAWN_FAILED {exc}")
                    continue
                active[task_id] = worker
                proc = process_identity(worker.pid)
                require(proc is None or proc[0] == worker.pid, "WORKER_NOT_GROUP_LEADER")
                state.attach(db, task_id, worker.pid, worker.pid, proc[1] if proc else None)
            if stop or state.is_paused(db):
                continue
            now = time.monotonic()
            if (resource_report is None or now - last_resource_at >= 1
                    or len(active) != resource_report["production_active"] + resource_report["comparison_active"]):
                resource_report = resource_snapshot(active, root, policy)
                last_resource_at = now
            report = state.snapshot(db, root, versions=versions, resources=resource_report)
            if not active:
                if any(row["state"] == "pending" and row["reason"] and row["reason"].endswith(f"_EXIT_{TRANSIENT_EXIT}")
                       and task_id not in waiting for task_id, row in state.records(db).items()):
                    continue
                for task_id, reason in waiting.items():
                    state.update(db, task_id, "blocked", reason)
                mark_stale_dependencies(db, plan)
                report = state.snapshot(db, root, versions=versions, resources=resource_snapshot(active, root, policy))
                print_json(report)
                return int(report["counts"]["passed"] + report["counts"]["reused"] != report["counts"]["total"])
            time.sleep(POLL_SECONDS)
    finally:
        if active:
            progress_workers(db, active, plan, root, disk_floor, stopping="interrupted")
            state.snapshot(db, root, versions=versions, resources=resource_snapshot(active, root, policy))
        for sig, handler in old_signals.items():
            signal.signal(sig, handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("command", choices=("plan", "run", "status", "pause", "resume"))
    args = parser.parse_args()
    if args.command in {"pause", "status"}:
        settings = control(args.policy.resolve())
        header(settings)
        root = path_of(settings["state_dir"])
        if args.command == "status":
            print_json(control(root / "status.json"))
            return 0
        with closing(state.connect(root)) as db:
            state.set_pause(db, True)
            try:
                with state.owner(root):
                    state.snapshot(db, root)
            except ContractError as exc:
                if str(exc) != "SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK":
                    raise
        print_json({"stage": STAGE, "pause_requested": True, "state_dir": str(root)})
        return 0
    config_path, policy_path = args.config.resolve(), args.policy.resolve()
    root, limits, plan, versions = load_plan(config_path, policy_path, verify_inputs=args.command == "plan")
    if args.command == "plan":
        print_json({"stage": STAGE, "schema_version": 1, "dry_run": True, "resource_limits": limits, "versions": versions,
                   "tasks": [{"id": k, "family": v["task"]["family"], "dependencies": v["task"]["dependencies"],
                              "identity": v["identity"], "resume_policy": v["task"]["resume_policy"]}
                             for k, v in plan.items()]})
        return 0
    root.mkdir(parents=True, exist_ok=True)
    with state.owner(root) as lock_fd, closing(state.connect(root, create=True)) as db:
        return execute(db, root, limits, plan, lock_fd, resume=args.command == "resume", versions=versions)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ContractError, KeyError, TypeError, ValueError, OSError, AttributeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        print_json({"stage": STAGE, "status": "REJECTED", "reason": str(exc)})
        raise SystemExit(2)

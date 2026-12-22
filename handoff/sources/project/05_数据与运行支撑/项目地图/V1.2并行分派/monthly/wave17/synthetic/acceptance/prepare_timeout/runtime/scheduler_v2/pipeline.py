"""Local scheduler for registered calculation and correctness-check commands."""

import argparse
from contextlib import ExitStack, closing
from hashlib import sha256
import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import sqlite3
import subprocess
import sys
import time

from contracts import (STAGE, MIB, ContractError, bounded, check_pin, control, declared_pin,
                       digest, encoded, header, load_plan, path_of, require)
from processes import (adapter_proof, completion_proof, group_rss, launch_proof, memory_available,
                       output_size, process_identity, spawn, target_disk)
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


def attempt_directory(root, row):
    phase = row["phase"]
    return root/"attempts"/row["id"]/f"{phase}-{row[phase + '_attempts']:03d}"


def worker_evidence(root, row):
    directory = attempt_directory(root, row)
    launch = launch_proof(directory, row["claim_token"]) if row["claim_token"] else None
    if launch is not None:
        require(launch["argv_sha256"] == row["claim_argv_sha256"] and
                (row["pid"] is None or row["pid"] == launch["pid"] == row["pgid"]) and
                (row["start_identity"] is None or row["start_identity"] == launch["start_identity"]),
                "ORPHAN_LAUNCH_DOES_NOT_MATCH_SQLITE_CLAIM")
    return launch, completion_proof(directory, launch)


def record_interrupted(db, root, row, launch, completion, reason):
    fields = {"pid": None, "pgid": None, "start_identity": None}
    if completion and row["phase"] == "compute" and completion["native_exit"] == 0:
        fields.update(phase="check", calculated=1)
        directory = attempt_directory(root, row)
        if not (directory/"exit.json").exists():
            terminal = terminal_proof(directory, launch, completion)
            state.atomic_json(directory/"exit.json", terminal | {
                "phase": row["phase"], "mode": row["mode"], "reason": None,
                "supervisor_exit": None, "reconciled_orphan": True,
                "peak_group_rss_sampled": None, "log_written_bytes": None, "log_discarded_bytes": None
            })
    state.update(db, row["id"], "interrupted", reason, **fields)


def reconcile(db, root):
    live = group_rss()
    for row in state.records(db).values():
        if row["state"] not in {"running", "checking"}:
            continue
        try:
            launch, completion = worker_evidence(root, row)
        except (ContractError, OSError, KeyError, ValueError) as exc:
            # The caller already holds the exclusive worker lease. Unverified markers
            # may not provide a result or authorize a signal.
            record_interrupted(db, root, row, None, None, f"NO_LIVE_ORIGINAL_PROCESS_EVIDENCE_DRIFT {exc}")
            continue
        pgid, pid, starting = ((launch["pgid"], launch["pid"], launch["start_identity"]) if launch
                               else (row["pgid"], row["pid"], row["start_identity"]))
        identity = process_identity(pid) if pid is not None else None
        if pgid is not None and (identity == (pgid, starting) or (pgid in live and identity is None)):
            reason = "LIVE_OWNED_WORKER_USE_RECOVER" if identity == (pgid, starting) else "LIVE_GROUP_IDENTITY_UNVERIFIED"
            raise ContractError(f'{reason} {row["id"]} {pid} {pgid}')
        record_interrupted(db, root, row, launch, completion, "UNSETTLED_ATTEMPT_NO_LIVE_ORIGINAL_PROCESS")


def verify_stored(row, node, root):
    recheck_inputs(node, "compute")
    recheck_inputs(node, "check")
    directory = root/"attempts"/row["id"]/f'check-{row["check_attempts"]:03d}'
    require(Path(row["receipt"]) == directory/"receipt.json", "STORED_RECEIPT_ROOT")
    require(checked_receipt(Path(row["receipt"]), node) == row["result_identity"], "STORED_RESULT_DRIFT")


def initial_state(db, plan, root, resume, resume_generation=None):
    if resume:
        resume = state.request_resume(db, resume_generation if resume_generation is not None else state.pause_generation(db))
    reconcile(db, root)
    state.register(db, plan)
    for task_id, row in state.records(db).items():
        if row["state"] not in state.SUCCESS:
            continue
        try:
            verify_stored(row, plan[task_id], root)
        except (ContractError, TypeError, ValueError, KeyError, OSError) as exc:
            state.update(db, task_id, "blocked", f"REUSE_EVIDENCE_DRIFT {exc}", receipt=None, result_identity=None)
    for task_id, row in state.records(db).items():
        if row["state"] == "blocked" and row["reason"].startswith(("WAITING_DEPENDENCY", "RESOURCE_UNAVAILABLE")):
            state.update(db, task_id, "pending")
        elif resume and not state.is_paused(db) and row["state"] in {"paused", "interrupted"}:
            state.update(db, task_id, "pending")
    # Archived reuse depends on the registered checker revalidating its bounded read set, which
    # can include payloads outside the declared output-control directory.
    for task_id, row in state.records(db).items():
        if row["state"] == "reused" and not state.is_paused(db):
            state.update(db, task_id, "pending", phase="check")
    refresh_dependencies(db, plan, root)


def refresh_dependencies(db, plan, root):
    """Hide completion while prerequisites are unsettled, preserving its old evidence."""
    rows = state.records(db)
    verified = set()
    for task_id, node in plan.items():
        row = rows[task_id]
        needs = set(node["task"]["dependencies"])
        if not needs <= verified:
            if row["state"] in state.SUCCESS:
                state.update(db, task_id, "blocked", "PREREQUISITE_REVALIDATION_PENDING", held_state=row["state"])
            continue
        if row["state"] == "blocked" and row["reason"] == "PREREQUISITE_REVALIDATION_PENDING":
            try:
                require(row["held_state"] in state.SUCCESS, "HELD_RECEIPT_STATE")
                verify_stored(row, node, root)
            except (ContractError, TypeError, ValueError, KeyError, OSError) as exc:
                state.update(db, task_id, "blocked", f"REUSE_EVIDENCE_DRIFT {exc}", held_state=None)
                continue
            state.update(db, task_id, row["held_state"], held_state=None)
            verified.add(task_id)
        elif row["state"] in state.SUCCESS:
            verified.add(task_id)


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


def terminal_proof(directory, launch, completion):
    adapter = adapter_proof(directory, launch)
    refs = {}
    for name in ("worker_launched", "adapter_launched", "worker_completed"):
        path = directory/f"{name}.json"
        if path.is_file():
            raw = bounded(path, 4096)
            refs[name] = {"path":str(path), "bytes":len(raw), "sha256":sha256(raw).hexdigest()}
    pid = completion["adapter_pid"] if completion else adapter["adapter_pid"] if adapter else None
    require(adapter is None or adapter["adapter_pid"] == pid, "ADAPTER_TERMINAL_PID_DRIFT")
    return {
        "schema_version": 2, "pid": pid, "adapter_pid": pid,
        "adapter_start_identity": adapter["adapter_start_identity"] if adapter else None,
        "supervisor_pid": launch["pid"] if launch else None,
        "supervisor_pgid": launch["pgid"] if launch else None,
        "supervisor_start_identity": launch["start_identity"] if launch else None,
        "claim_token": launch["claim_token"] if launch else None,
        "native_exit": completion["native_exit"] if completion else None, "proofs": refs,
    }


def attempt_end(db, node, worker, *, code=None, reason=None, next_state=None):
    task = node["task"]
    task_id, phase = worker.task_id, worker.phase
    launch = launch_proof(worker.directory, worker.claim_token)
    completion = completion_proof(worker.directory, launch)
    proof = terminal_proof(worker.directory, launch, completion)
    record = proof | {"phase": phase, "mode": worker.mode, "supervisor_exit": worker.process.returncode,
              "reconciled_orphan": False,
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
            failures = state.records(db)[task_id]["check_failures"] + 1
            state.update(db, task_id, "failed", f"INVALID_CHECK_RECEIPT {exc}", check_failures=failures, **fields)
        else:
            state.update(db, task_id, "reused" if worker.mode == "reuse" else "passed",
                         receipt=str(worker.receipt), result_identity=result_identity, **fields)
    else:
        row = state.records(db)[task_id]
        failures_key = f"{phase}_failures"
        failures = row[failures_key] + 1
        no_outputs = not any(Path(path).exists() for path in task["outputs"])
        retry = (code == TRANSIENT_EXIT and reason is None and phase == "compute"
                 and failures < task["max_attempts"]
                 and (no_outputs or task["resume_policy"] == "checkpoint"))
        state.update(db, task_id, "pending" if retry else "failed",
                     reason or f"{phase.upper()}_EXIT_{code}", **(fields | {failures_key: failures}))
    worker.process.stdout.close()


def progress_workers(db, active, plan, root, disk_floor, *, stopping=None):
    groups = group_rss() if active else {}
    errors = []
    for task_id, worker in list(active.items()):
        node = plan[task_id]
        try:
            worker.drain()
            worker.last_rss = groups.get(worker.pid, 0)
            worker.peak_rss = max(worker.peak_rss, worker.last_rss)
            reason = worker_limit(worker, node, root, disk_floor)
            code = worker.process.poll()
            if code is not None:
                # A settled adapter result wins over a same-tick pause. The outer loop will not
                # dispatch its next stage while the pause flag is set.
                if worker.pid in group_rss():
                    worker.stop()
                    reason = reason or "WORKER_EXIT_LEFT_PROCESS_GROUP_MEMBER"
                worker.drain(final=True)
                completion = worker_completion(worker)
                raw = completion["native_exit"] if completion else code
                if raw == 0 and completion is None:
                    reason = reason or "SUPERVISOR_EXIT_WITHOUT_NATIVE_COMPLETION"
                attempt_end(db, node, worker, code=raw, reason=reason)
            elif stopping or reason:
                worker.stop()
                completion = worker_completion(worker)
                if stopping and reason is None and completion and completion["native_exit"] == 0:
                    attempt_end(db, node, worker, code=0)
                else:
                    attempt_end(db, node, worker, code=completion["native_exit"] if completion else worker.process.returncode,
                                reason=reason or "OPERATOR_STOP", next_state=stopping)
            else:
                continue
            del active[task_id]
        except (ContractError, OSError, subprocess.SubprocessError) as exc:
            errors.append(f"{task_id}: {exc}")
    if errors:
        raise ContractError("WORKER_GROUP_CONTROL_ERRORS " + "; ".join(errors))


def worker_completion(worker):
    return completion_proof(worker.directory, launch_proof(worker.directory, worker.claim_token))


def worker_limit(worker, node, root, disk_floor):
    if worker.peak_rss > worker.resource["rss_bytes"]:
        return "WORKER_GROUP_RSS_CAP"
    if time.monotonic() > worker.deadline and worker.process.poll() is None:
        return "WORKER_TIMEOUT"
    try:
        paths = [path_of(p) for p in node["task"]["outputs"]]
        if min(target_disk(path) for path in [root, *paths]) < disk_floor:
            return "WORKER_DISK_RESERVE"
        paths = paths if worker.phase == "compute" else [worker.directory]
        if output_size(paths, worker.resource["output_bytes"]) > worker.resource["output_bytes"]:
            return "WORKER_OUTPUT_CAP"
    except (ContractError, OSError) as exc:
        return f"OUTPUT_MEASUREMENT_ERROR {exc}"
    return None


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


def recover(root):
    """Stop only provable orphan groups owned by this v2 SQLite ledger; never restart them."""
    with closing(state.connect(root)) as db, state.conductor(root):
        state.set_pause(db, True)
        owner = state.read_owner(db)
        if owner and process_identity(owner["pid"]) == (owner["pgid"], owner["start_identity"]):
            print_json({"status": "LIVE_SCHEDULER_PAUSE_REQUESTED", "pid": owner["pid"], "effects": False})
            return 3
        groups = {}
        rows = [row for row in state.records(db).values() if row["state"] in {"running", "checking"}]
        errors = []
        for row in rows:
            try:
                launch, _ = worker_evidence(root, row)
                pgid = launch["pgid"] if launch else row["pgid"]
                pid = launch["pid"] if launch else row["pid"]
                identity = launch["start_identity"] if launch else row["start_identity"]
                if pgid is None:
                    continue
                candidates = [(pid, identity)]
                member = adapter_proof(attempt_directory(root, row), launch)
                if member:
                    candidates.append((member["adapter_pid"], member["adapter_start_identity"]))
                require(pgid not in groups, "ORPHAN_GROUP_ASSIGNED_TWICE")
                groups[pgid] = candidates
            except (ContractError, OSError, KeyError, ValueError) as exc:
                errors.append(f'{row["id"]} {exc}')

        def signal_verified(pgid, signum):
            if any(identity and process_identity(pid) == (pgid, identity) for pid, identity in groups[pgid]):
                try:
                    os.killpg(pgid, signum)
                except ProcessLookupError:
                    return False
                return True
            return False

        sent = []
        for pgid in groups:
            try:
                if signal_verified(pgid, signal.SIGTERM):
                    sent.append(pgid)
            except (ContractError, OSError) as exc:
                errors.append(f"{pgid} {exc}")
        delay = time.monotonic() + 1.5
        while set(sent) & group_rss().keys() and time.monotonic() < delay:
            time.sleep(0.04)
        remaining = set(sent) & group_rss().keys()
        for pgid in remaining:
            try:
                if not signal_verified(pgid, signal.SIGKILL):
                    errors.append(f"ORPHAN_GROUP_IDENTITY_LOST {pgid}")
            except (ContractError, OSError) as exc:
                errors.append(f"{pgid} {exc}")
        until = time.monotonic() + 4
        while True:
            try:
                with state.owner(root):
                    require(not errors, "ORPHAN_RECOVERY_ERRORS " + "; ".join(errors))
                    reconcile(db, root)
                    snapshot = root/"status.json"
                    last_resources = control(snapshot).get("resources", {}) if snapshot.is_file() else {}
                    report = state.snapshot(db, root, resources=last_resources | {
                        "production_active":0, "comparison_active":0, "reserved_rss_bytes":0,
                        "observed_group_rss_bytes":0, "reserved_output_bytes":0,
                        "observed_at":state.now(), "state_volume_free_disk_bytes":target_disk(root)})
                    print_json({"status":"OWNED_ORPHANS_RECONCILED_PAUSED", "signaled_groups": sent,
                                "task_ids": [row["id"] for row in rows], "paused": report["paused"], "effects":False})
                    return 0
            except ContractError as exc:
                if str(exc) != "SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK":
                    raise
                if time.monotonic() >= until:
                    suffix = "; ".join(errors)
                    raise ContractError(f"RECOVERY_LEASE_STILL_HELD_UNATTESTED_GROUP {suffix}") from exc
                time.sleep(0.06)


def inherited_production_lease(fd, path, root):
    require(fd >= 3 and path is not None, "PRODUCTION_LEASE_ARGUMENTS")
    path = path_of(str(path))
    require(not path.is_relative_to(root), "PRODUCTION_LEASE_IS_INSIDE_PRIVATE_STATE")
    held = os.fstat(fd)
    expected = path.stat()
    identity = held.st_dev, held.st_ino
    require(stat.S_ISREG(held.st_mode) and identity == (expected.st_dev, expected.st_ino),
            "PRODUCTION_LEASE_FILE_IDENTITY")
    with path.open("rb") as observer:
        seen = os.fstat(observer.fileno())
        require(identity == (seen.st_dev, seen.st_ino), "PRODUCTION_LEASE_FILE_IDENTITY")
        try:
            fcntl.flock(observer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise ContractError("PRODUCTION_LEASE_WAS_NOT_HELD")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ContractError("PRODUCTION_LEASE_NOT_OWNED_BY_DESCRIPTOR") from exc
    return fd


def execute(db, root, policy, plan, lock_fd, resume, versions, resume_generation=None,
            production_lease_fd=None):
    if not resume and state.is_paused(db):
        print_json(state.snapshot(db, root, versions=versions, resources=resource_snapshot({}, root, policy)))
        return 3
    active = {}
    stop = False
    disk_floor = policy["min_free_disk_bytes"]
    last_resource_at = 0
    resource_report = None

    def interrupt(_sig, _frame):
        nonlocal stop
        stop = True

    old_signals = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        initial_state(db, plan, root, resume, resume_generation)
        while True:
            paused = state.is_paused(db)
            if stop or paused:
                progress_workers(db, active, plan, root, disk_floor, stopping="interrupted" if stop else "paused")
                print_json(state.snapshot(db, root, versions=versions, resources=resource_snapshot(active, root, policy)))
                return 130 if stop else 3
            progress_workers(db, active, plan, root, disk_floor)
            refresh_dependencies(db, plan, root)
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
                if row[f"{phase}_failures"] >= task["max_attempts"]:
                    state.update(db, task_id, "blocked", f"{phase.upper()}_FAILURE_CAP")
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
                argv = task["command"] if phase == "compute" else task["check_command"]
                claim = state.claim(db, task_id, phase, mode, digest(argv))
                if claim is None or stop or state.is_paused(db):
                    if claim is not None:
                        state.update(db, task_id, "interrupted", "INTERRUPTED_BEFORE_SPAWN")
                    break
                attempt, token = claim
                try:
                    worker = spawn(task, node["identity"], phase, mode, attempt, resource, root, lock_fd,
                                   policy.get("log_bytes", MIB), token, production_lease_fd=production_lease_fd)
                except (ContractError, OSError) as exc:
                    key = f"{phase}_failures"
                    state.update(db, task_id, "failed", f"SPAWN_FAILED {exc}", **{key: row[key]+1})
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
                refresh_dependencies(db, plan, root)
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
    parser.add_argument("command", choices=("plan", "run", "status", "pause", "resume", "recover"))
    parser.add_argument("--production-lease-fd", type=int)
    parser.add_argument("--production-lease-path", type=Path)
    args = parser.parse_args()
    production_lease_fd = None
    if args.production_lease_fd is not None or args.production_lease_path is not None:
        require(args.command in {"run", "resume"} and args.production_lease_fd is not None,
                "PRODUCTION_LEASE_ARGUMENTS")
        settings = control(args.policy.resolve())
        header(settings)
        production_lease_fd = inherited_production_lease(
            args.production_lease_fd, args.production_lease_path, path_of(settings["state_dir"]))
    resume_generation = None
    if args.command in {"pause", "status", "resume", "recover"}:
        settings = control(args.policy.resolve())
        header(settings)
        root = path_of(settings["state_dir"])
        if args.command == "status":
            print_json(control(root / "status.json"))
            return 0
        if args.command == "recover":
            return recover(root)
        if args.command == "pause":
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
        if (root/"pipeline.sqlite3").is_file():
            with closing(state.connect(root)) as db:
                resume_generation = state.pause_generation(db)
        else:
            resume_generation = 0
    config_path, policy_path = args.config.resolve(), args.policy.resolve()
    configured_root, limits, plan, versions = load_plan(config_path, policy_path, verify_inputs=args.command == "plan")
    if args.command == "resume":
        require(root == configured_root, "STATE_DIRECTORY_DRIFT_DURING_RESUME")
    root = configured_root
    if args.command == "plan":
        print_json({"stage": STAGE, "schema_version": 1, "dry_run": True, "resource_limits": limits, "versions": versions,
                   "tasks": [{"id": k, "family": v["task"]["family"], "dependencies": v["task"]["dependencies"],
                              "identity": v["identity"], "resume_policy": v["task"]["resume_policy"]}
                             for k, v in plan.items()]})
        return 0
    state.require_v2_if_present(root)
    root.mkdir(parents=True, exist_ok=True)
    with ExitStack() as lease:
        with state.conductor(root):
            lock_fd = lease.enter_context(state.owner(root))
            db = lease.enter_context(closing(state.connect(root, create=True)))
            pid = os.getpid()
            group, start = process_identity(pid)
            state.publish_owner(db, {"pid":pid, "pgid":group, "start_identity":start})
        return execute(db, root, limits, plan, lock_fd, resume=args.command == "resume", versions=versions,
                       resume_generation=resume_generation, production_lease_fd=production_lease_fd)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ContractError, KeyError, TypeError, ValueError, OSError, AttributeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        print_json({"stage": STAGE, "status": "REJECTED", "reason": str(exc)})
        raise SystemExit(2)

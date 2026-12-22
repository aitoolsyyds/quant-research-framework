"""Metadata-only original TECH265 successors and a bounded read-only predecessor watcher."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = next(p for p in HERE.parents if p.name == "量化研究")
TECH = HERE.parents[1]
LANES = TECH.parent
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
GENERIC = GOAL / "technical_generic_scope_execution_v2"
QUEUE = GOAL / "technical_generic_execution_queue_v1/lane_0/QUEUE.json"
HISTORY = GOAL / "technical_full_history_scope_v1"
STATS = FACTOR / "技术265进度统计/技术265进度_当前.json"
OLD = TECH / "next_legacy_reuse_after_198060_candidate"
OLD_WORKER = OLD / "future.py"
SCOPED = HERE.parent / "middle_year_capacity_sample_candidate"
EARLIER = SCOPED / "native_123136_2014_candidate"
EARLIER_BOARD = EARLIER / "attempt-001/controller_launch"
EXPECTED = FACTOR / "V1.2全量验收/tech265_00_2014_expected_isolated_003"
EXPECTATION = SCOPED / "bucket00_2014_expected_candidate/controller_exact_2014_B_run_003/RESULT.json"
NATIVE, YEAR = 123648, "2014"
COLD_NATIVE, COLD_YEAR = 195180, "2013"
LOCK = LANES / "v12-heavy.lock"
PINNED = {
    EXPECTATION: "47c2566c08877b5e91c9923b4082aedade5176b46292b5b91208ca0e791c543c",
    EARLIER / "RELEASE.json": "19b831fc9bfe96c805a579f0fec8d89519763287c3cabebd7e81e9e9c50be9c6",
    OLD_WORKER: "50a2c19d8dc925bef6007b3484fd14f02dc302f0493b2724b2947d5991aaac8a",
    OLD / "preflight.py": "b0a768817b8f0b3ecbc485a07c15e4ebbf6fa72955574f0d69c8238755ee6dfe",
    OLD / "PREFLIGHT_2013_195180.json": "753b08a3d8ee5e50eddf774712c97afff5c0eab4e55a7d926a88ee79bc9168a1",
}
BODY_TYPES = {".parquet", ".csv", ".gz", ".zip", ".npz", ".npy", ".arrow", ".sqlite", ".duckdb", ".feather"}


class Pending(ValueError):
    pass


def need(state, reason):
    if not state:
        raise ValueError(reason)


def fence(event, args):
    if event.startswith(("socket.", "fcntl.")):
        raise PermissionError("READ_ONLY_METADATA_NO_LOCK_OR_NETWORK")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        flags = args[2] or 0
        if flags & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("READ_ONLY_METADATA")
        if path.suffix in BODY_TYPES or path.name.endswith(".lock") or "dependency_windows" in path.name:
            raise PermissionError("METADATA_ONLY:" + str(path))


def raw(path):
    need(path.resolve() == path and path.is_relative_to(ROOT) and path.is_file()
         and path.stat().st_size < 64 << 20, "BOUNDED_ORIGINAL_METADATA_REQUIRED:" + str(path))
    return path.read_bytes()


def pin(path, data=None):
    value = raw(path) if data is None else data
    return {"path": str(path), "bytes": len(value), "sha256": hashlib.sha256(value).hexdigest()}


def read(path):
    return json.loads(raw(path))


def exact(ref, path=None):
    path = Path(ref["path"]) if path is None else path
    data = raw(path)
    need(pin(path, data) == ref, "ORIGINAL_PIN_DRIFT:" + str(path))
    return json.loads(data)


def sealed(path):
    ref = pin(path)
    need(ref["sha256"] == PINNED[path], "FROZEN_SOURCE_DRIFT:" + str(path))
    return ref


def zero(value):
    return type(value) is int and value == 0


def actual_time(value):
    dt = datetime.fromisoformat(value)
    need(dt.utcoffset() is not None, "EXPLICIT_UTC_OFFSET_REQUIRED")
    return dt


def verify_cold():
    refs = [sealed(path) for path in (OLD_WORKER, OLD / "preflight.py", OLD / "PREFLIGHT_2013_195180.json")]
    plan = exact(refs[-1])
    cmd = [sys.executable, "-I", "-B", "-c",
           "import runpy,sys; from pathlib import Path; "
           "target=sys.argv[1]; sys.path.insert(0,str(Path(target).parent)); "
           "sys.argv=sys.argv[1:]; runpy.run_path(target,run_name='__main__')",
           str(OLD_WORKER), "verify-retained", COLD_YEAR]
    check = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True, timeout=30)
    need(check.returncode == 0, "PINNED_ORIGINAL_COLD_LANE_REFUSED:" + check.stderr[-2000:])
    receipt = json.loads(check.stdout)
    use = [tuple([r["pid"], r["exit"]]) for r in plan["old_actual_a"]]
    need(use == [(24949, 0), (84398, 0), (44681, 0), (8137, 0), (89314, 1)]
         and (plan["native"], plan["year"], plan["frozen_observation_keys"], plan["old_keys"], plan["missing_keys"])
            == (COLD_NATIVE, COLD_YEAR, 79632, 74576, 5056) and plan["old_offsets"] == list(range(248, 12, -4))
         and plan["missing_offsets"] == [12, 8, 4, 0] and plan["original_b_fixed_samples"] == 0
         and plan["recovery"]["resolved_same_python_module"] is True, "EXACT_RETAINED_59_PLUS_FOUR_CONTRACT")
    inode_sizes = {}
    total = 0
    for ref in plan["old_body_identity_without_read"]:
        path = Path(ref["path"])
        info = path.lstat()
        need(info.st_size == ref["bytes"] and path.resolve() == path, "RETAINED_BODY_INODE_OR_BYTES_CHANGED")
        total += info.st_size
        inode_sizes[(info.st_dev, info.st_ino)] = info.st_blocks * 512
    owner = Path(plan["old_output"])
    return {"scope": plan["scope"], "retained_keys": 74576, "new_A_keys": 5056, "structure_B_keys": 79632,
            "fixed_B_samples": 0, "offsets": plan["missing_offsets"], "original_role": "READ_OWNED_FRAME_THEN_FULL_COLD_B",
            "new_D74_A_B_body_opens_allowed": 0, "prior_failed_pid": 89314, "prior_actual_A_waits": plan["old_actual_a"],
            "original_readonly_actual_exit": check.returncode, "original_readonly_output": receipt,
            "source_certificate": plan["frame"], "pinned": refs, "retained_body_logical_bytes": total,
            "retained_body_allocated_bytes": sum(inode_sizes.values()), "retained_body_files": len(plan["old_body_identity_without_read"]),
            "annual_adapter": plan["a_b_source"], "original_output": str(owner),
            "fresh_future_receipt_owner": str(OLD / "attempt-001/2013-195180"),
            "limits": plan["limits"], "source_clock": {"min": "1997-12-31", "cutoff": "2013-12-31"}}


def fresh():
    accession = sealed(EXPECTATION)
    summary = exact(accession)
    wait = exact(summary["actual_wait"], EXPECTATION.with_name("WAIT.json"))
    launch = exact(wait["launch"], EXPECTATION.with_name("LAUNCH.json"))
    need(wait["source"] == "ACTUAL_OWNER_SUBPROCESS_WAIT" and zero(wait["actual_exit"])
         and wait["pid"] == launch["pid"] == 31021 and summary["preserved_prior_output_rows_matched"] == 60,
         "ACTUAL_RETAINED_003_EXPECTATION_REQUIRED")
    original = exact(summary["original_expected"], EXPECTED / "EXPECTED_READY.json")
    scoped = exact(summary["scoped_result"], EXPECTED / "SCOPED_RESULT.json")
    exact(scoped["independent_dependencies"], EXPECTED / "ordered_sample_dependencies.json")
    source_grant = exact(scoped["role_authority"])
    source_scope = read(EXPECTED / "SCOPE_READY.json")
    target = exact(source_scope["targets"], EXPECTED / "TARGETS.json")
    pre = exact(source_scope["prespecified"], EXPECTED / "PRESPECIFIED_READY.json")
    carrier = exact(read(QUEUE)["scopes"][120]["carrier_binding"])
    queue = read(QUEUE)["scopes"]
    planned = next(row for row in read(GENERIC / "PLAN.json")["scopes"] if (row["bucket"], row["year"]) == (0, YEAR))
    history_chart = read(HISTORY / "BUCKET_YEAR_SCOPE.json")
    year = exact(next(row for row in history_chart["rows"] if row["scope_id"] == "tech265.00.2014")["year_scope"], None)
    year_job = next(row for row in year["jobs"] if row["native"] == NATIVE)
    days = target["targets"][str(NATIVE)]
    coords = [r for r in original["expected_rows"] + original["stc_expected_rows"] if r["key"][1] == f"SHARADAR:{NATIVE}"]
    next_witness = [r for r in original["expected_rows"] + original["stc_expected_rows"] if r["key"][1] == "SHARADAR:124352"]
    parts = carrier["parts"]
    need(queue[120] == planned and (planned["bucket"], planned["year"]) == (0, YEAR)
         and (queue[121]["bucket"], queue[121]["year"]) == (2, YEAR)
         and sorted(map(int, target["targets"]))[:3] == [123136, NATIVE, 124352]
         and len(days) == year_job["observations"] == 252 and year_job["component_keys"] == 79632
         and hashlib.sha256(json.dumps(days, separators=(",", ":")).encode()).hexdigest() == year_job["observation_dates_sha256"]
         and Counter(row["state"] for row in coords) == {"FINITE": 12}
         and Counter(row["state"] for row in next_witness) == {"SOURCE_NULL": 8}
         and len(target["targets"]["124352"]) == 29 and original["target_sha256"] == target["target_sha256"]
         and pre["target_sha256"] == original["target_sha256"] and original["tolerance"] == {"abs": 1e-12, "rel": 1e-12}
         and not os.path.lexists(Path(planned["write_path"])), "ORIGINAL_NEXT_2014_SEAT_OR_SCOPE_DRIFT")
    need(parts == source_scope["parts"] == source_grant["allowed_prepared_parts"]
         and source_grant["allow_producer_A"] is False and len(parts) == 12
         and sum(ref["bytes"] for ref in parts) == 54817381, "ORIGINAL_PREPARED_ROLE_NOT_BOUND")
    nidx = exact(carrier["native_index"])
    needed = [row for row in nidx["observations"][str(NATIVE)]["windows"] if row["day_start"] <= days[-1]]
    cache = {ref["path"]: ref for ref in parts}
    need(needed and all(cache[row["path"]]["sha256"] == row["part_sha256"] for row in needed),
         "EXACT_NEW_NATIVE_FROZEN_PREPARED_WINDOWS")
    for ref in parts:
        p = Path(ref["path"])
        need(p.lstat().st_size == ref["bytes"] and p.resolve() == p, "D74_EXACT_PATH_METADATA_CHANGED")
    names = ("generic.py", "run.py", "recover.py")
    return {"scope": f"tech265.00.{YEAR}.{NATIVE}", "observations": 252, "keys": 79632, "blocks": 63,
            "strict_bucket_successor": [123136, NATIVE, 124352], "same_bucket_reserved_next": {"native": 124352,
            "days": 29, "keys": 9164, "frozen_source_null": 8}, "lane_position_1based": 121,
            "position_in_bucket_1based": 2, "frozen_B_samples": 12, "sample_states": dict(Counter(r["state"] for r in coords)),
            "tolerance": original["tolerance"], "oracle": summary["original_expected"], "expected_actual_wait": summary["actual_wait"],
            "prepared_body_grant_required_role": "A_INITIAL_COMPUTE_FOR_THIS_SECURITY_YEAR", "A_first_exact_12_parts": parts,
            "A_first_prepared_bytes": 54817381, "source_clock": {"min": min(row["day_start"] for row in needed),
            "cutoff": days[-1], "native_window_count": len(needed)}, "A_continuation_and_B_D74_allowed": 0,
            "public_calendar": carrier["calendar"], "original_inventory": planned["inventory_scope"],
            "qualification_date_sha": year_job["observation_dates_sha256"], "queue": pin(QUEUE),
            "original_generic_entry": [pin(GENERIC / name) for name in names],
            "requested_future_owner": str(HERE / "attempt-001/native_123648_2014"),
            "caps": {"output_bytes": 64 << 20, "threads": 2, "phase_rss_bytes": 1 << 30, "phase_wall_seconds": 7200,
                     "disk_reserve_bytes": 8 << 30, "phase_log_bytes": 16 << 20}}


def pid_evidence():
    check = subprocess.run(["/bin/ps", "-ax", "-o", "pid=,ppid=,command="],
                           text=True, capture_output=True, timeout=5, check=True)
    target = re.compile(r"/2013-195180/|/native_123648_2014/|(?<!\w)195180_segment00[1-6](?!\w)"
                        r"|technical_bucket44_remaining_years_v1/2013/.*(?<!\d)195180(?!\d)")
    exact_workers = []
    for row in check.stdout.splitlines():
        fields = row.strip().split(None, 2)
        if len(fields) == 3 and target.search(fields[2]):
            exact_workers.append({"pid": int(fields[0]), "ppid": int(fields[1])})
    return exact_workers


def resources():
    disk = shutil.disk_usage(ROOT)
    cmd = ["/usr/sbin/sysctl", "-n", "hw.logicalcpu", "hw.memsize", "kern.memorystatus_vm_pressure_level"]
    cpus, memory, pressure = map(int, subprocess.run(cmd, text=True, capture_output=True,
        timeout=5, check=True).stdout.split())
    return {"logical_cpus": cpus, "memory_total": memory, "pressure_level": pressure, "local_free": disk.free,
            "disk_reserve": 8 << 30, "cold_and_fresh_output_caps": (256 + 64) << 20,
            "two_phase_group_rss_cap": 2 << 30, "host_memory_headroom_not_proved": True}


def earlier_holds(report):
    frozen_snapshot = Path(report["snapshot"])
    snap_ref = pin(frozen_snapshot)
    snapshot = exact(snap_ref, frozen_snapshot)
    cases = {("2010", 188096): (0, "188096_segment002", "COMPACT_MEMBER_PATH"),
             ("2010", 186049): (1, "186049_segment002", "UNPINNED_PURE_CODE:"),
             ("2010", 123074): (2, "123074_segment001", None),
             ("2010", 114563): (3, "114563_segment002", None),
             ("2011", 198316): (44, "198316_segment004", "COMPACT_MEMBER_PATH")}
    out = []
    for record in snapshot["records"]:
        coordinate = record["year"], record["native"]
        if coordinate not in cases or record["complete_READY"] is not False:
            continue
        bucket, phase, marker = cases[coordinate]
        year, native = coordinate
        scope = f"tech265.{bucket:02}.{year}"
        if year == "2011":
            base = GOAL / "technical2011_bucket44_queue_1_v1"
            outer = pin(base / "PROGRESS.json")
        else:
            base = GENERIC / "scopes" / f"bucket_{bucket:02}" / year
            old_fail = GOAL / "technical_generic_execution_queue_v1" / f"lane_{bucket % 2}/scopes" / scope / "FAILED.json"
            outer = pin(old_fail)
        phase_dir = base / "native" / phase
        wait, log = phase_dir / "compute.exit.json", phase_dir / "compute.log"
        if marker is None:
            need(not wait.exists(), "OLDER_UNREAPED_PHASE_CHANGED_REVIEW")
            evidence = {"hold": "ORIGINAL_PHASE_LAUNCH_WITHOUT_OWN_WAIT",
                        "original_launch": pin(phase_dir / "compute.launch.json")}
        else:
            row = read(wait)
            need(row["native_exit"] == 1 and marker in raw(log).decode(), "OLDER_NATIVE_FAILURE_EVIDENCE_CHANGED")
            evidence = {"hold": marker, "original_wait": pin(wait), "original_log": pin(log), "pid": row["pid"]}
        out.append({"scope": scope, "native": native, "retained_keys": record["committed_keys"],
                    "owner": record["output"], "outer": outer} | evidence)
    need(len(out) == 5, "OLDER_CANDIDATE_INVENTORY_MOVED")
    return {"snapshot": snap_ref, "not_selected_without_exact_recovery": out}


def observe():
    stats = pin(STATS)
    latest = exact(stats)
    scope = {(COLD_NATIVE, COLD_YEAR), (NATIVE, YEAR), (123136, YEAR)}
    computed = [row for row in latest["computed_rows"] if (row["native"], row["year"]) in scope]
    accepted = [row for row in latest["accepted_rows"] if (row["native"], row["year"]) in scope]
    need(not any((row["native"], row["year"]) in {(COLD_NATIVE, COLD_YEAR), (NATIVE, YEAR)}
                 for row in computed + accepted), "CANDIDATE_ALREADY_COMPLETE_OR_ACCEPTED_REPLAN")
    older = earlier_holds(latest)
    cold, new = verify_cold(), fresh()
    need(pin(STATS) == stats, "AUTHORITATIVE_STATISTICS_CHANGED_DURING_READ")
    occupants = pid_evidence()
    return {"status": "READ_ONLY_TWO_NATIVE_CONTRACTS_VERIFIED_NO_START", "at": datetime.now(timezone.utc).isoformat(),
            "selection": {"earliest_reusable_cross_year_cold": cold, "first_numeric_successor_in_same_original_bucket": new},
            "predecessor_done_in_report": computed, "predecessor_accepted_in_report": accepted,
            "latest_report": stats, "earlier_preserved": older, "candidate_pids_observed": occupants, "shared_inode_ownership_not_asserted": True,
            "resources": resources(), "production_started": False, "production_lock_opened": False, "formal_credit": 0}


def predecessor(board=EARLIER_BOARD, lock=LOCK):
    final_path = board / "FINAL_READBACK.json"
    wait_path = board / "WAIT.json"
    if not final_path.is_file():
        if wait_path.is_file():
            seen = read(wait_path)
            if not zero(seen["native_exit"]):
                raise ValueError("PRESERVE_ACTUAL_123136_NATIVE_FAILURE")
        raise Pending("WAIT_ACTUAL_123136_2014_A_B_PARENT_AND_SAME_INODE_RELEASE")
    if board == EARLIER_BOARD:
        control = exact(sealed(EARLIER / "RELEASE.json"))
        need(control["members"]["controller.py"] == pin(EARLIER / "controller.py"),
             "ORIGINAL_123136_CONTROLLER_SOURCE_DRIFT")
    final_ref = pin(final_path)
    final = exact(final_ref, final_path)
    need(final["status"] == "ACTUAL_123136_2014_ORIGINAL_A_B_SAME_INODE_CLOSED" and zero(final["formal_credit"])
         and final["scope"] == "tech265.00.2014.123136", "PREDECESSOR_SUCCESS_STATUS_AND_SCOPE_REQUIRED")
    wait = exact(final["parent_wait"], wait_path)
    launch = exact(wait["launch"], board / "LAUNCH.json")
    result = exact(final["result"], board / "RESULT.json")
    released = exact(final["same_inode_release"], board / "SAME_INODE_RELEASE.json")
    inode = lock.lstat()
    identity = {"path": str(lock), "device": inode.st_dev, "inode": inode.st_ino}
    need(not lock.is_symlink() and result["same_inode"] == launch["inherited_exclusive_inode"] == identity
         and all(released[key] == item for key, item in identity.items())
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and released["acquired"] is released["closed"] is True
         and released["parent_actual_wait"] == final["parent_wait"] and released["pair_result"] == final["result"],
         "EXACT_PREDECESSOR_SAME_INODE_PROOF_REQUIRED")
    expected = [('compute', f'123136_segment{i:03d}') for i in range(1, 7)] + [('check', '123136')]
    exact(launch["slot"], board.parent / "SLOT.json")
    owner = board.parent / "native_123136_2014"
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]) and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and final["scope"] == wait["scope"] == launch["scope"] == result["scope"] and wait["pid"] == launch["pid"]
         and result["status"] == "ACTUAL_ORIGINAL_A_AND_B_PASSED" and launch["slot"] == result["slot"]
         and wait["stdout"] == pin(board / "native.stdout") and wait["stderr"] == pin(board / "native.stderr")
         and [(r["role"], r["task"]) for r in result["phases"]] == expected,
         "ACTUAL_PREDECESSOR_PARENT_AND_PHASE_ORDER_REQUIRED")
    for phase in result["phases"]:
        task, role = phase["task"], phase["role"]
        folder = owner / "native" / task
        w = exact(phase["wait"], folder / (role + ".exit.json"))
        l = exact(phase["launch"], folder / (role + ".launch.json"))
        intent = exact(phase["intent"], folder / "INTENT.json")
        need(phase["log"] == pin(folder / (role + ".log")) and w["source"] == "OWN_SUBPROCESS_WAIT"
             and zero(w["native_exit"]) and w["reason"] is None and w["pid"] == l["pid"] == phase["pid"]
             and intent["parent_pid"] == wait["pid"] and intent["slot"] == result["slot"] and intent["argv"] == l["argv"],
             "PREDECESSOR_ORIGINAL_A_B_WAIT_MISMATCH")
    physical = result["checked"]
    original_b = exact(physical["check"], owner / "CHECK_123136.json")
    need(original_b["native"] == 123136 and physical["ready"] == original_b["ready"] == pin(owner / "runs/123136/READY.json")
         and (physical["structure_keys"], physical["fixed_finite_samples"], physical["committed_blocks"]) == (79632, 12, 63)
         and physical["formal_credit"] == 0, "PREDECESSOR_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_REQUIRED")
    window = [actual_time(ts) for ts in (launch["at"], wait["at"], released["acquired_at"], released["closed_at"])]
    need(window == sorted(window) and pin(final_path) == final_ref, "PREDECESSOR_RELEASE_TIME_OR_SOURCE_DRIFT")
    return {"scope": final["scope"], "final": final_ref, "actual_native_wait": final["parent_wait"],
            "same_inode_release": final["same_inode_release"], "same_inode": identity, "minimum_start": released["closed_at"]}


def dispatch_template():
    prior = predecessor()
    data = observe()
    host = data["resources"]
    if data["candidate_pids_observed"]:
        raise Pending("WAIT_TARGET_OWNER_PROCESS_ALREADY_VISIBLE")
    if host["pressure_level"] != 1 or host["local_free"] < host["disk_reserve"] + host["cold_and_fresh_output_caps"]:
        raise Pending("WAIT_ORIGINAL_LOCAL_RESOURCE_RESERVES")
    return {"status": "UNSIGNED_COLD_FIRST_THEN_SEPARATE_FRESH_ROLE", "predecessor": prior,
            "observation": data, "mode": "serial_from_current_evidence", "cold_immutable_owner_resume": True,
            "cold_role": "current coordinator exact 2013/195180 retained-owner resume and original B scope",
            "fresh_role": "current explicit A approval for 2014/123648 exact D74 role and 12 original sources",
            "requirements": ["verify newest reserved scope and actual same inode with the original coordinator",
                             "cold A and B actual success before releasing and signing the fresh seat",
                             "fresh never reuses 123136 A permission; B reuses exact 003 independent output",
                             "this template never signs, opens the inode, or launches production"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preview", "gate", "wait"))
    parser.add_argument("--wait-seconds", type=int, default=900)
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_READ_ONLY_INVOCATION_REQUIRED")
    need(1 <= args.wait_seconds <= 14400, "BOUNDED_WATCH_INTERVAL_REQUIRED")
    sys.addaudithook(fence)
    if args.mode == "preview":
        return observe()
    deadline = time.monotonic() + args.wait_seconds
    while True:
        try:
            return dispatch_template()
        except Pending:
            if args.mode != "wait" or time.monotonic() >= deadline:
                raise
            time.sleep(min(10, max(0, deadline - time.monotonic())))


if __name__ == "__main__":
    try:
        answer, code = main(), 0
    except Pending as exc:
        answer, code = {"status": "WAITING_READ_ONLY", "reason": str(exc), "production_started": False}, 75
    except (OSError, ValueError, TypeError, KeyError, AssertionError, subprocess.SubprocessError) as exc:
        answer, code = {"status": "REFUSED_PRESERVE_READ_ONLY", "reason": str(exc), "production_started": False}, 2
    print(json.dumps(answer, ensure_ascii=False, indent=2))
    raise SystemExit(code)

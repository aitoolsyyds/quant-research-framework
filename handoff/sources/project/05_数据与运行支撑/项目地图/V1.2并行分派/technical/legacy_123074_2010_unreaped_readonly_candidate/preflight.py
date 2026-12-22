"""Read-only accounting for the original stopped-but-unreaped 123074/2010 attempt."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROOT = next(folder for folder in HERE.parents if folder.name == "量化研究")
FACTOR = ROOT/"因子研究与量化选股"
GOAL = FACTOR/"Goal接手推进_2026-12-03"
GENERIC = GOAL/"technical_generic_scope_execution_v2"
QUEUE = GOAL/"technical_generic_execution_queue_v1/lane_0"
SCOPE = GENERIC/"scopes/bucket_02/2010"
BOARD = GOAL/"technical_bucket02_2010_production_v1"
CONTINUE = BOARD/"continue"
ACTION = CONTINUE/"actions/tech265.02.2010.native.123074"
A = SCOPE/"native/123074_segment001"
OWNER = SCOPE/"runs/123074"
NATIVE_ROOT = OWNER/"123074"
STATUS = FACTOR/"技术265进度统计/技术265进度_当前.json"
PROCESS_SOURCE = FACTOR/"本地自动流水线_2026-12-03/scheduler_v2/processes.py"
NATIVE = 123074
TASK = "tech265.02.2010"
BODY = {".gz", ".parquet", ".npz", ".npy", ".csv", ".arrow", ".feather", ".zip", ".zst", ".db", ".sqlite", ".duckdb"}


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def fence(event, args):
    if event.startswith(("socket.", "fcntl.")) or event in {"os.kill", "os.killpg", "os.link", "os.symlink"}:
        raise PermissionError("ONLY_READ_ONLY_NO_SIGNALS_OR_LEASES")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        if (args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC)
                or path.suffix.lower() in BODY or path.suffix == ".lock" or "dependency_windows" in path.name):
            raise PermissionError("ONLY_READ_ONLY_METADATA:" + str(path))
        if path.is_relative_to(NATIVE_ROOT):
            need(path.name in {"COMMIT.json", "BOUNDARY.json", "window_manifest.json"},
                 "NO_OLD_PRODUCT_BODY_OR_STAGING:" + str(path))


def data(path):
    need(path.is_file() and path.resolve() == path and path.is_relative_to(ROOT) and path.stat().st_size < 64 << 20,
         "BOUNDED_ORIGINAL_CONTROL_ONLY:" + str(path))
    return path.read_bytes()


def pin(path):
    raw = data(path)
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(data(path))


def checked(ref):
    path = Path(ref["path"])
    need(pin(path) == ref, "SEALED_ORIGINAL_METADATA_DRIFT:" + str(path))
    return read(path)


def identity_engine():
    need(pin(PROCESS_SOURCE)["sha256"] == "f1e8e8cfe4cbe88e0d93c0b5a61be41d738573e2bb14d4931a3be379be67bffd",
         "ORIGINAL_PROCESS_IDENTITY_IMPLEMENTATION_DRIFT")
    sys.path.insert(0, str(PROCESS_SOURCE.parent))
    spec = spec_from_file_location("_original_123074_process_identity", PROCESS_SOURCE)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def stamp(path):
    ref = path.lstat()
    need(stat.S_ISREG(ref.st_mode) and path.resolve() == path, "ORIGINAL_OUTPUT_METADATA_FILE_REQUIRED:" + str(path))
    return {"path": str(path), "device": ref.st_dev, "inode": ref.st_ino, "bytes": ref.st_size, "mtime_ns": ref.st_mtime_ns}


def proc_observation(original, expected):
    wanted = [item["pid"] for item in expected]
    ps = subprocess.run(["/bin/ps", "-ww", "-p", ",".join(map(str, wanted)),
                         "-o", "pid=,ppid=,pgid=,state=,lstart="], text=True, capture_output=True, timeout=5, check=False)
    need(ps.returncode in (0, 1) and not ps.stderr, "ACTUAL_OLD_PID_LIST_NOT_READABLE")
    rows = {int(line.split()[0]): line.strip() for line in ps.stdout.splitlines() if line.strip()}
    all_cmds = subprocess.check_output(["/bin/ps", "-ww", "-ax", "-o", "pid=,ppid=,state=,command="], text=True, timeout=5)
    wanted_commands = ("recover.py compute 123074_segment001", "run.py native 2 2010 123074", str(BOARD/"handoff.py"))
    active = []
    for raw in all_cmds.splitlines():
        fields = raw.split(None, 3)
        if len(fields) == 4 and any(fields[3].endswith(marker) for marker in wanted_commands):
            active.append({"pid": int(fields[0]), "ppid": int(fields[1]), "state": fields[2],
                           "argv_sha256": sha256(fields[3].encode()).hexdigest()})
    value = []
    for item in expected:
        pid = item["pid"]
        identity = original.process_identity(pid)
        value.append({"role": item["role"], "pid": pid, "expected_identity": item["identity"], "actual_identity": identity,
                      "same_live_identity": identity == tuple(item["identity"]), "ps_actual": rows.get(pid)})
    return {"at": datetime.now(timezone.utc).isoformat(), "saved_processes": value, "exact_argv_workers": active}


def old_processes():
    pause_path = GOAL/"USER_PAUSE_20261204T125807Z.json"
    prior_resume_path = GOAL/"ROOT_RESUME_20261204_AFTER_PARALLEL_GOAL.json"
    handoff = read(CONTINUE/"STARTED.json")
    supervisor = read(ACTION/"launch.json")
    child = read(A/"compute.launch.json")
    expected = [{"role": role, "pid": row["pid"], "identity": row["identity"]}
                for role, row in (("scope_handoff_parent", handoff), ("single_native_supervisor", supervisor), ("original_A_child", child))]
    closed = read(pause_path)
    pause_rows = {row["pid"]: row for row in closed["processes"]}
    want = [6599, 52427, 52470]
    need([row["pid"] for row in expected] == want and read(BOARD/"HANDOFF_DISPATCH.json")["pid"] == want[0]
         and pause_rows[want[1]]["ppid"] == want[0] and pause_rows[want[2]]["ppid"] == want[1]
         and all(pause_rows[pid]["action"] == "SIGSTOP" and pause_rows[pid]["after"]["stat"].startswith("T") for pid in want)
         and supervisor["argv"][-5:] == [str(GENERIC/"run.py"), "native", "2", "2010", "123074"]
         and child["argv"][-3:] == [str(SCOPE/"recover.py"), "compute", "123074_segment001"],
         "EXACT_ORIGINAL_PARENT_CHILD_AND_PAUSED_IDENTITY_DRIFT")
    earlier = read(prior_resume_path)
    need(datetime.fromisoformat(earlier["at"]) < datetime.fromisoformat(closed["at"]),
         "EARLIER_RESUME_MAY_NOT_COVER_LATER_PAUSE")
    required = (A/"compute.exit.json", ACTION/"exit.json", CONTINUE/"TERMINAL.json", CONTINUE/"FAILED.json",
                SCOPE/"segments/123074_segment001.json", SCOPE/"CHECK_123074.json", SCOPE/"native/123074/check.exit.json",
                OWNER/"READY.json", NATIVE_ROOT/"READY.json")
    original = identity_engine()
    first = proc_observation(original, expected)
    absence = {str(path): not path.exists() for path in required}
    second = proc_observation(original, expected)
    need(all(absence.values()) and all(not path.exists() for path in required)
         and all(not observe["exact_argv_workers"]
                 and all(row["ps_actual"] is None and row["actual_identity"] is None for row in observe["saved_processes"])
                 for observe in (first, second)), "CURRENT_OWNER_OR_REAL_WAIT_CHANGED_PRESERVE_AND_RECHECK")
    return {"historical_pause": pin(pause_path), "historical_pause_at": closed["at"],
            "earlier_resume": pin(prior_resume_path), "earlier_resume_at": earlier["at"],
            "old_pause_records": [pause_rows[pid] for pid in want], "original_identity_source": pin(PROCESS_SOURCE),
            "real_launches": [pin(CONTINUE/"STARTED.json"), pin(ACTION/"launch.json"), pin(A/"compute.launch.json")],
            "observations": [first, second], "paths_absent": absence, "compute_and_action_logs_metadata_only": [
                stamp(A/"compute.log"), stamp(ACTION/"stdout.log")],
            "status": "OLD_IDENTITIES_NOT_LIVE_NO_ORIGINAL_WAIT_OR_TERMINAL",
            "exit_code": None, "exit_cause": None}


def lineage_and_frozen():
    old_failure_path = QUEUE/"scopes"/TASK/"FAILED.json"
    old_failure = read(old_failure_path)
    old_attempt = Path(old_failure["attempt"])
    old_terminal = old_attempt/"TERMINAL.json"
    earlier = read(old_terminal)
    start = CONTINUE/"STARTED.json"
    need(old_attempt.parent == QUEUE/"attempts" and old_failure["scope_id"] == TASK
         and old_failure["status"] == "SCOPE_FAILURE_PRESERVED"
         and "CANONICAL_PERMITTED_ARTIFACT:" + str(GENERIC/"PLAN.json") in old_failure["error"]
         and earlier["status"] == "REPEATED_IDENTICAL_FAILURE_STOPPED_FOR_REVIEW" and old_failure["formal_credit"] == 0
         and old_failure_path.stat().st_mtime_ns < start.stat().st_mtime_ns,
         "EARLIER_OUTER_LANE_REFUSAL_MUST_BE_DISTINCT_FROM_CURRENT_PARTIAL_NATIVE")
    item = read(QUEUE/"QUEUE.json")["scopes"][1]
    generic_item = read(GENERIC/"PLAN.json")["scopes"][2]
    continued = read(BOARD/"PLAN.json")
    need(item == generic_item == continued["scope"] == read(start)["scope"] and
         (item["bucket"], item["year"], Path(item["write_path"])) == (2, "2010", SCOPE),
         "ORIGINAL_FROZEN_SCOPE_RANK_DRIFT")
    target_map = read(SCOPE/"TARGETS.json")
    expected = read(SCOPE/"EXPECTED_READY.json")
    frozen = read(SCOPE/"PRESPECIFIED_READY.json")
    scope = read(SCOPE/"SCOPE_READY.json")
    carrier = checked(item["carrier_binding"])
    inventory = checked(item["inventory_scope"])
    days = target_map["targets"][str(NATIVE)]
    order = sorted(map(int, target_map["targets"]))
    own = [row for axis in ("expected_rows", "stc_expected_rows") for row in expected.get(axis, [])
           if row["key"][1] == "SHARADAR:123074"]
    need((order.index(NATIVE)+1, len(order), len(days)) == (3, 45, 252)
         and target_map["target_sha256"] == expected["target_sha256"] == frozen["target_sha256"]
         and (scope["definitions"], scope["components"]) == (265, 316)
         and expected["before_production"] is True and len(own) == 16
         and len({tuple(row["key"]) for row in own}) == 16
         and all(row["state"] == "FINITE" and row["key"][0] in days for row in own)
         and scope["parts"] == carrier["parts"] and scope["qual_npz"] == inventory["qualification_array"]
         and len(scope["parts"]) == 11, "2010_BUCKET02_ORIGINAL_D74_SCOPE_OR_FIXED_ARITHMETIC_DRIFT")
    state = read(BOARD/"scope_evidence/NATIVE_PROGRESS.json")
    need(state["scope_id"] == TASK and state["checked_natives"] == [119298] and state["formal_credit"] == 0,
         "ORIGINAL_SCOPE_PROGRESS_ADVANCED")
    return {"global_scope_ordinal": 3, "lane": 0, "lane_ordinal": 2, "native_ordinal": 3, "natives_in_scope": 45,
            "original_generic_queue": pin(QUEUE/"QUEUE.json"), "original_generic_plan": pin(GENERIC/"PLAN.json"),
            "approved_single_scope_plan": pin(BOARD/"PLAN.json"), "root_handoff_admission": pin(BOARD/"HANDOFF_ADMISSION.json"),
            "last_actual_scope_progress": pin(BOARD/"scope_evidence/NATIVE_PROGRESS.json"),
            "earlier_generic_lane_failure": pin(old_failure_path), "earlier_generic_lane_terminal": pin(old_terminal),
            "old_outer_error_applies_only_to_earlier_lane": old_failure["error"],
            "approved_source_carrier": item["carrier_binding"], "frozen_targets": pin(SCOPE/"TARGETS.json"),
            "frozen_B": pin(SCOPE/"EXPECTED_READY.json"), "B_fixed_samples": {"FINITE": 16},
            "D74_licensed_members": len(scope["parts"]), "total_observations": len(days),
            "component_keys": len(days)*316}, days, scope


def prefix(days, scope):
    commits, physical_metadata = [], []
    expected = list(range(248, -1, -4))
    binding = read(OWNER/"SCOPE.json")
    directory_state = sorted(path.name for path in NATIVE_ROOT.iterdir())
    stages = [name for name in directory_state if name.startswith(".block_pending_") or name.startswith(".frame_pending_")]
    blocks = [offset for offset in expected if (NATIVE_ROOT/f"block_{offset:03d}"/"COMMIT.json").is_file()]
    need(blocks == [248, 244] and set(NATIVE_ROOT.glob("block_*")) == {
         NATIVE_ROOT/f"block_{offset:03d}" for offset in blocks} and not stages, "ORIGINAL_UNCOMMITTED_OUTPUT_OR_PREFIX_DRIFT")
    for offset in blocks:
        folder = NATIVE_ROOT/f"block_{offset:03d}"
        ref = pin(folder/"COMMIT.json")
        row = checked(ref)
        need(row["native"] == NATIVE and row["dates"] == days[offset:offset+4] and row["keys"] == 1264
             and row["binding"] == binding and sum(row["states"].values()) == row["keys"]
             and set(row["tables"]) == {"clock", "contract", "envelope", "evidence_refs", "facts", "path_refs", "shared"},
             "ORIGINAL_EXACT_COMMITTED_COORDINATES")
        for table, reference in row["tables"].items():
            path = folder/(table+".parquet")
            found = stamp(path)
            need(found["bytes"] == reference["bytes"] and found["path"] == reference["path"],
                 "ORIGINAL_TABLE_PHYSICAL_METADATA_DRIFT")
            physical_metadata.append(found | {"declared_sha256": reference["sha256"]})
        commits.append({"offset": offset, "metadata": ref, "dates": row["dates"], "keys": row["keys"], "declared_states": row["states"]})
    logs = list(OWNER.glob("RUN_*.jsonl"))
    need(len(logs) == 1, "ORIGINAL_ONE_EXECUTION_METADATA_LOG_REQUIRED")
    ledger = [json.loads(line) for line in data(logs[0]).splitlines()]
    need(ledger[0] == {"binding": binding, "event": "START", "pid": 52470}
         and [(item["native"], item["offset"], item["keys"]) for item in ledger if item["event"] == "BLOCK_COMMITTED"]
         == [(NATIVE, index, 1264) for index in blocks]
         and ledger[-1]["event"] == "BLOCK_COMMITTED"
         and [item["member"] for item in ledger if item["event"] == "BEFORE_OPEN"] == scope["parts"],
         "ACTUAL_PRODUCER_START_OPEN_OR_LAST_COMMIT_METADATA_DRIFT")
    source = NATIVE_ROOT/"source_frame"
    boundary = read(source/"BOUNDARY.json")["boundary"]
    window = read(source/"window_manifest.json")
    complete, = [ref for ref in scope["input_controls"] if Path(ref["path"]).name == "INPUT_COMPLETE.json"]
    native, = window["natives"]
    source_frame = stamp(source/"window.parquet")
    coordinate = stamp(NATIVE_ROOT/"coordinate_window.parquet")
    need(boundary["native_id"] == NATIVE and boundary["origin"] == "REAL" and boundary["namespace"] == 1
         and boundary["coverage_end"] == days[-1] and boundary["qualification_target_sha256"] == binding["schedule"]
         and boundary["input_complete_sha256"] == complete["sha256"] and boundary["native_index_sha256"] == scope["native_index"]["sha256"]
         and native["native"] == NATIVE and native["rows"] == 3272 and source_frame["bytes"] == window["parquet"]["bytes"]
         and binding["scope"] == [NATIVE] and window["binding"] == binding | {"native": NATIVE, "end": days[-1]}
         and sorted(path.name for path in NATIVE_ROOT.iterdir()) == directory_state,
         "ORIGINAL_FROZEN_WINDOW_OR_PAYLOAD_METADATA_MOVED")
    return {"metadata_verified_only": True, "original_body_hashes_independently_verified": False, "owner": str(OWNER),
            "metadata_ledger": pin(logs[0]), "last_ledger_event": ledger[-1],
            "committed_blocks": commits, "metadata_only_tables": physical_metadata,
            "uncommitted_block_or_frame_drafts_found": stages,
            "retained_observations": 8, "retained_keys": 2528, "retained_observation_dates": [days[244], days[-1]],
            "remaining_blocks": expected[2:], "remaining_keys": 77104, "remaining_observations": 244,
            "remaining_observation_dates": [days[0], days[243]],
            "historical_D74_open_count": len(scope["parts"]), "historical_window_metadata": pin(source/"window_manifest.json"),
            "original_input_complete": complete, "source_frame_metadata_only": source_frame,
            "coordinate_window_metadata_only": coordinate}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "USE_ORIGINAL_ISOLATED_READBACK")
    sys.addaudithook(fence)
    history, days, scope = lineage_and_frozen()
    ctl_before = pin(STATUS)
    official = {field: [row for row in read(STATUS)[field] if str(row["year"]) == "2010" and row["native"] == NATIVE]
                for field in ("computed_rows", "accepted_rows")}
    need(not any(official.values()), "NEW_FORMAL_OR_WHOLE_NATIVE_CREDIT_FOUND")
    kept = prefix(days, scope)
    custody = old_processes()
    need(pin(STATUS) == ctl_before, "FORMAL_PROGRESS_MOVED_DURING_AUDIT")
    return {"status": "PRESERVE_ORIGINAL_PARTIAL_PREFIX_PRIOR_PROCESSES_GONE_NO_ACTUAL_WAIT",
            "observed_at": datetime.now(timezone.utc).isoformat(), "scope": TASK+"/123074",
            "lineage": history, "actual_process_custody": custody, "prefix": kept,
            "formal_progress_read_only": ctl_before, "computed_or_accepted_for_this_native": official,
            "production_lock_opened": False, "process_signals_sent": 0, "formal_writes": 0,
            "market_prepared_or_old_product_body_reads": 0, "formal_credit": 0,
            "next_required_evidence": ["Original A/parent wait if an authentic supervisor receipt is recovered; otherwise preserve as unobserved exit",
               "Separately approved original C140 readback of only 14 committed tables, the coordinate window and public calendar",
               "Controller-bound fresh single-security cold continuation conserving the two old commits, with the actual latest production predecessor and unique owner",
               "Actual new A and original B, 79,632 structural keys and 16 fixed FINITE numerical samples, followed by true parent wait and same-inode release"]}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))

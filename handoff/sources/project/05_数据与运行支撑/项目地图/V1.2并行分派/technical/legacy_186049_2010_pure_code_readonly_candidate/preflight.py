"""Read only the 186049/2010 frozen lineage, actual terminal and current public code."""
from contextlib import redirect_stdout
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
import os
from pathlib import Path
import runpy
import stat
import sys

HERE = Path(__file__).resolve().parent
ROOT = next(p for p in HERE.parents if p.name == "量化研究")
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
GENERIC = GOAL / "technical_generic_scope_execution_v2"
SCOPE = GENERIC / "scopes/bucket_01/2010"
QUEUE = GOAL / "technical_generic_execution_queue_v1/lane_1"
OLD_OWNER = SCOPE / "runs/186049"
OLD_NATIVE = OLD_OWNER / "186049"
SOURCE = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
B28 = SOURCE / "B_递归77共享上下文_v28"
OPERATOR_GROUP = "A_复合时序与Hilbert组件_v5"
BOOK = FACTOR / "技术265进度统计/技术265进度_当前.json"
NATIVE = 186049
TASK = "tech265.01.2010"
PINNED = {
    "component.py": "41555b0508bac37b1dca5a51ac5a1d2da7becbaa8f53cec8d020f3552b746fb6",
    "bindings.json": "f2df7e111d0988fae65ee2dd2d8170f41ae71c5dc38d4f8a3ce5239a59c3a7e7",
}
BODY = {".parquet", ".csv", ".gz", ".zip", ".npz", ".npy", ".arrow", ".feather", ".duckdb", ".sqlite", ".zst"}


def need(state, why):
    if not state:
        raise ValueError(why)


def pin(path):
    need(path.resolve() == path and path.is_file() and path.is_relative_to(ROOT), "EXACT_LOCAL_METADATA_PATH:" + str(path))
    data = path.read_bytes()
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def read(path):
    need(path.resolve() == path and path.stat().st_size < 64 << 20, "BOUNDED_METADATA_ONLY:" + str(path))
    return json.loads(path.read_bytes())


def ref_read(reference):
    path = Path(reference["path"])
    need(pin(path) == reference, "ORIGINAL_METADATA_PIN_DRIFT:" + str(path))
    return read(path)


def metadata(path, expected_bytes=None):
    entry = path.lstat()
    need(path.resolve() == path and stat.S_ISREG(entry.st_mode) and
         (expected_bytes is None or entry.st_size == expected_bytes), "ORIGINAL_BODY_PATH_OR_SIZE_DRIFT:" + str(path))
    return {"path": str(path), "bytes": entry.st_size, "device": entry.st_dev, "inode": entry.st_ino, "mtime_ns": entry.st_mtime_ns}


def fence(public_calendar):
    public_opens = []
    blocked_attempts = []

    def audit(event, args):
        if event.startswith(("socket.", "fcntl.")):
            raise PermissionError("READ_ONLY_NO_NETWORK_OR_PRODUCTION_LEASE")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("READ_ONLY_SCOPE:" + str(path))
        if path == public_calendar:
            public_opens.append(str(path))
            return
        if (path.suffix.lower() in BODY or "dependency_windows" in path.name or path.suffix == ".lock"
                or path.is_relative_to(OLD_NATIVE) and path.name not in ("COMMIT.json", "BOUNDARY.json", "window_manifest.json")):
            blocked_attempts.append(str(path))
            raise PermissionError("READ_ONLY_METADATA_NO_FORBIDDEN_BODY_OPEN:" + str(path))

    sys.addaudithook(audit)
    return public_opens, blocked_attempts


def frozen():
    order_path = QUEUE / "QUEUE.json"
    original = read(GENERIC / "PLAN.json")
    order = read(order_path)
    job = order["scopes"][0]
    need((job["bucket"], job["year"]) == (1, "2010") and job == original["scopes"][1]
         and Path(job["write_path"]) == SCOPE, "EXACT_ORIGINAL_2010_01_QUEUE_PRIORITY_REQUIRED")
    scope = read(SCOPE / "SCOPE_READY.json")
    targets = read(SCOPE / "TARGETS.json")
    prespecified = read(SCOPE / "PRESPECIFIED_READY.json")
    expected = read(SCOPE / "EXPECTED_READY.json")
    inventory = ref_read(job["inventory_scope"])
    carrier = ref_read(job["carrier_binding"])
    need(scope["parts"] == carrier["parts"] and scope["calendar"] == carrier["calendar"]
         and scope["native_index"] == carrier["native_index"] and scope["input_controls"] == carrier["input_controls"]
         and scope["qual_npz"] == inventory["qualification_array"]
         and (scope["year"], scope["bucket"], scope["definitions"], scope["components"]) == ("2010", 1, 265, 316)
         and targets["target_sha256"] == prespecified["target_sha256"] == expected["target_sha256"],
         "EXACT_D74_CARRIER_AND_FROZEN_UNIVERSE_CHANGED")
    ordered = sorted(map(int, targets["targets"]))
    native_ordinal = ordered.index(NATIVE) + 1
    lane_driver = QUEUE.parent/"run.py"
    lane_code = lane_driver.read_text()
    need((native_ordinal, len(ordered)) == (9, 41) and "for sid in sorted(target['targets'],key=int):" in lane_code
         and "PRIOR_NATIVE_ARTIFACTS_WITHOUT_VERIFIED_CHECK_PRESERVED" in lane_code,
         "EXACT_ORIGINAL_SECURITY_ORDINAL_OR_PRESERVE_RULE_CHANGED")
    days = targets["targets"][str(NATIVE)]
    schedule_hash = sha256(json.dumps({str(NATIVE): days}, separators=(",", ":")).encode()).hexdigest()
    need(days == sorted(set(days)) and (len(days), days[0], days[-1]) == (81, "2010-01-04", "2010-04-29"),
         "EXACT_NATIVE_186049_OBSERVATION_SEQUENCE")
    original_samples = [row for key in ("expected_rows", "stc_expected_rows") for row in expected[key]
                        if row["key"][1] == "SHARADAR:186049"]
    need(not original_samples and expected["before_production"] and expected["effects"] is False
         and expected["all_keys_independent_arithmetic"] is False, "EXACT_FROZEN_B_SUBSET_CHANGED")
    return {"lane": 1, "lane_ordinal": 1, "overall_frozen_ordinal": 2, "queue": pin(order_path),
            "security_ordinal_in_bucket_year": native_ordinal, "total_securities_in_bucket_year": len(ordered),
            "generic_lane_driver": pin(lane_driver), "original_lane_refuses_existing_unchecked_native": True,
            "generic_plan": pin(GENERIC/"PLAN.json"), "inventory": job["inventory_scope"], "carrier": job["carrier_binding"],
            "approved_scope_metadata": pin(SCOPE/"SCOPE_READY.json"), "target_plan": pin(SCOPE/"TARGETS.json"),
            "original_expected_B": pin(SCOPE/"EXPECTED_READY.json"), "original_release": pin(SCOPE/"PRODUCTION_RELEASE.json"),
            "observation_sha": schedule_hash, "B_frozen_samples": 0, "components": scope["components"]}, days, scope


def old_evidence(days, scope):
    binding = read(OLD_OWNER/"SCOPE.json")
    window_meta = read(OLD_NATIVE/"source_frame/window_manifest.json")
    boundary = read(OLD_NATIVE/"source_frame/BOUNDARY.json")
    expect = list(range((len(days)-1)//4*4, -1, -4))
    blocks = [offset for offset in expect if (OLD_NATIVE/f"block_{offset:03d}/COMMIT.json").is_file()]
    need(blocks == expect[:len(blocks)] == list(range(80, 35, -4))
         and set(OLD_NATIVE.glob("block_*")) == {OLD_NATIVE/f"block_{offset:03d}" for offset in blocks}
         and not any(OLD_NATIVE.glob(".block_pending_*"))
         and not any(OLD_NATIVE.glob(".frame_pending_*")), "EXACT_IMMUTABLE_PREFIX_ONLY")
    need(binding["scope"] == [NATIVE] and binding["mode"] == "prepared_real"
         and boundary["boundary"]["qualification_target_sha256"] == binding["schedule"]
         and boundary["boundary"]["native_index_sha256"] == scope["native_index"]["sha256"]
         and boundary["boundary"]["native_id"] == NATIVE and boundary["boundary"]["origin"] == "REAL"
         and boundary["boundary"]["coverage_end"] == days[-1] and boundary["boundary"]["coverage_start"] <= days[0],
         "ORIGINAL_WINDOW_BOUNDARY_NOT_FROZEN_FOR_THIS_NATIVE")
    kept = []
    for offset in blocks:
        folder = OLD_NATIVE/f"block_{offset:03d}"
        path = folder/"COMMIT.json"
        commit = read(path)
        slots = days[offset:offset+4]
        need(commit["native"] == NATIVE and commit["binding"] == binding and commit["dates"] == slots
             and commit["keys"] == len(slots)*316 and sum(commit["states"].values()) == commit["keys"]
             and set(commit["tables"]) == {"clock", "contract", "envelope", "evidence_refs", "facts", "path_refs", "shared"},
             "ORIGINAL_BLOCK_CONTRACT_CHANGED:" + str(offset))
        stamps = []
        for key, table in commit["tables"].items():
            expected_path = folder/(key+".parquet")
            need(Path(table["path"]) == expected_path, "ORIGINAL_PAYLOAD_OWNER_CHANGED:" + key)
            stamps.append(metadata(expected_path, table["bytes"]) | {"declared_sha256": table["sha256"]})
        kept.append({"offset": offset, "first_date": slots[0], "last_date": slots[-1], "keys": commit["keys"],
                     "commit": pin(path), "payload_metadata_only": stamps})
    logs = {}
    for path in OLD_OWNER.glob("RUN_*.jsonl"):
        events = [json.loads(line) for line in path.read_bytes().splitlines()]
        first = events[0]
        need(first["event"] == "START" and first["binding"] == binding and first["pid"] not in logs,
             "SINGLE_ORIGINAL_RUN_LOG_PER_NATIVE_WAIT_REQUIRED")
        logs[first["pid"]] = (path, events)
    terminal = []
    for number in (1, 2):
        label = f"186049_segment{number:03d}"
        family = SCOPE/"native"/label
        launch, wait = read(family/"compute.launch.json"), read(family/"compute.exit.json")
        logfile, events = logs.pop(wait["pid"])
        actual_blocks = [row["offset"] for row in events if row["event"] == "BLOCK_COMMITTED"]
        actual_opens = [row["member"] for row in events if row["event"] == "BEFORE_OPEN"]
        need(wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["native_exit"] == number-1
             and launch["pid"] == wait["pid"] and launch["identity"] == wait["identity"]
             and launch["argv"][-3:] == [str(SCOPE/"recover.py"), "compute", label]
             and actual_blocks == (blocks if number == 1 else [])
             and actual_opens == (scope["parts"] if number == 1 else []), "EXACT_ORIGINAL_A_CUSTODY")
        terminal.append({"launch": pin(family/"compute.launch.json"), "wait": pin(family/"compute.exit.json"),
                         "log": pin(logfile), "pid": wait["pid"], "exit": wait["native_exit"],
                         "blocks": actual_blocks, "D74_opened_parts": len(actual_opens)})
    first_done = read(SCOPE/"segments/186049_segment001.json")
    need(first_done["native"] == NATIVE and first_done["pid"] == terminal[0]["pid"]
         and first_done["result"]["complete"] is False and (first_done["result"]["published"], first_done["result"]["keys"]) == (12, 14220)
         and first_done["result"]["opens"] == scope["parts"] and not logs
         and not (SCOPE/"segments/186049_segment002.json").exists()
         and not (SCOPE/"CHECK_186049.json").exists() and not (SCOPE/"native/186049/check.exit.json").exists()
         and not (OLD_OWNER/"READY.json").exists() and not (OLD_NATIVE/"READY.json").exists(),
         "ORIGINAL_SUCCESS_ONLY_PARTIAL_AND_B_STILL_ABSENT")
    failure_path = SCOPE/"native/186049_segment002/compute.log"
    failure = failure_path.read_text().splitlines()[-1]
    outer_path = QUEUE/"scopes"/TASK/"FAILED.json"
    failure_record = read(outer_path)
    need(failure_record["status"] == "SCOPE_FAILURE_PRESERVED" and failure_record["scope_id"] == TASK
         and failure_record["formal_credit"] == 0, "ACTUAL_OUTER_FAILURE_INTACT")
    attempt = Path(failure_record["attempt"])
    need(attempt.is_relative_to(QUEUE/"attempts") and attempt.parent == QUEUE/"attempts", "WRONG_ORIGINAL_ATTEMPT_OWNER")
    lane_terminal = read(attempt/"TERMINAL.json")
    need(lane_terminal["status"] == "REPEATED_IDENTICAL_FAILURE_STOPPED_FOR_REVIEW" and lane_terminal["formal_credit"] == 0,
         "ORIGINAL_LANE_TERMINAL_CHANGED")
    missing = expect[len(blocks):]
    need(sum(row["keys"] for row in kept) == 14220 and len(missing)*4*316 == 11376, "FROZEN_KEY_RECONCILIATION")
    parquet = window_meta["parquet"]
    window, = window_meta["natives"]
    need(window["native"] == NATIVE and window["rows"] == 812 and window_meta["binding"] == (
         binding | {"native": NATIVE, "end": days[-1]}), "ORIGINAL_WINDOW_IDENTITY_CHANGED")
    return {"native_owner": str(OLD_OWNER), "old_binding": pin(OLD_OWNER/"SCOPE.json"),
            "first_a_success_metadata": pin(SCOPE/"segments/186049_segment001.json"),
             "original_scope_failure": pin(outer_path), "original_failed_stderr": pin(failure_path), "failure": failure,
            "original_lane_terminal": pin(attempt/"TERMINAL.json"), "lane_terminal_status": lane_terminal["status"],
            "actual_A_phases": terminal, "retained_blocks": kept, "retained_keys": 14220, "retained_days": 45,
            "missing_offsets": missing, "remaining_keys": 11376, "remaining_observations": 36,
            "remaining_dates": [days[0], days[35]], "planned_keys": len(days)*316,
            "old_ready_or_B_present": False, "source_frame_boundary": pin(OLD_NATIVE/"source_frame/BOUNDARY.json"),
            "source_frame_manifest": pin(OLD_NATIVE/"source_frame/window_manifest.json"),
            "retained_window_metadata_only": metadata(OLD_NATIVE/"source_frame/window.parquet", parquet["bytes"]) | {"declared_sha256": parquet["sha256"], "rows_declared": window["rows"]},
            "coordinate_sidecar_metadata_only": metadata(OLD_NATIVE/"coordinate_window.parquet")}


def operator(failure):
    component, registry = B28/"component.py", B28/"bindings.json"
    need(all(pin(B28/name)["sha256"] == expected for name, expected in PINNED.items()), "CURRENT_B28_PIN_DRIFT")
    registered = read(registry)
    rule = registered["groups"][OPERATOR_GROUP]
    ref = rule["operator"]
    canonical = Path(ref["path"])
    alias_root = ROOT/"02_因子研究与量化选股"
    legacy = alias_root/canonical.relative_to(FACTOR)
    need(failure == "ValueError: UNPINNED_PURE_CODE:" + str(legacy)
         and canonical == SOURCE/OPERATOR_GROUP/"native.py"
         and alias_root.is_symlink() and alias_root.resolve() == FACTOR
         and legacy.resolve() == canonical and legacy.samefile(canonical)
         and pin(canonical) == ref and ref in registered["public_code_pins"], "OLD_ERROR_OR_CURRENT_PUBLIC_OPERATOR_CHANGED")
    spec = spec_from_file_location("_readonly_original_b28_runtime", component)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    denied = canonical.with_name("non_frozen_186049_operator.py")
    with module.isolated():
        runtime = module.Runtime(module.data())
        original = runtime.module("native", legacy)
        need(original is runtime.module("native", canonical) and Path(original.__file__) == canonical,
             "ORIGINAL_FORMULA_OPERATOR_NOT_SAME_LOADED_MODULE")
        try:
            runtime.module("native", denied)
        except ValueError as rejected:
            need(str(rejected) == "UNPINNED_PURE_CODE:" + str(denied), "ORIGINAL_UNPINNED_REJECTION_DRIFT")
        else:
            raise ValueError("ORIGINAL_RUNTIME_ADMITTED_UNPINNED_PATH")
        pins = len(runtime.pins)
    return {"registered_public": True, "legacy_error_path": str(legacy), "legacy_alias_root": str(alias_root),
            "alias_root_link_inode": alias_root.lstat().st_ino, "canonical_operator": ref,
            "current_resolved_metadata": metadata(canonical), "same_loaded_module": True,
            "unknown_path_rejected": True, "B28_registered_code_pins": pins, "formula_calls": 0,
            "B28_component": pin(component), "B28_registry": pin(registry)}


def original_probe():
    entry = SCOPE/"recover.py"
    saved = sys.argv[:]
    stream = StringIO()
    try:
        sys.argv[:] = [str(entry), "probe", "scope"]
        with redirect_stdout(stream):
            runpy.run_path(str(entry), run_name="__main__")
    finally:
        sys.argv[:] = saved
    report = json.loads(stream.getvalue())
    need(report["status"] == "PINNED_ENTRY_PATH_IMPORT_PROBE_PASSED_NO_ORACLE"
         and (report["year"], report["bucket"]) == ("2010", 1)
         and report["quote_reads"] == report["oracle_calls"] == report["production_calls"] == 0,
         "ORIGINAL_SCOPE_PROBE_DID_NOT_ACCEPT_EXACT_CONTROLS")
    return {"entry": pin(entry), "argv_tail": ["probe", "scope"], "exit": 0, "receipt": report}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "ORIGINAL_ISOLATED_READONLY_PREVIEW_REQUIRED")
    release = read(GENERIC/"RELEASE.json")
    calendar, = [ref for ref in release["pins"] if Path(ref["path"]).suffix == ".gz"]
    calendar_path = Path(calendar["path"])
    need(calendar_path.name == "XNAS_alias_schedule_1971_2026.csv.gz"
         and calendar["sha256"] == "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14",
         "UNEXPECTED_GZ_IN_PUBLIC_CODE_PINS")
    public_reads, blocked = fence(calendar_path)
    base, days, scope = frozen()
    current_before = pin(BOOK)
    progress = read(BOOK)
    official = {field: [r for r in progress[field] if str(r["year"]) == "2010" and r["native"] == NATIVE]
                for field in ("computed_rows", "accepted_rows")}
    need(not any(official.values()), "186049_ALREADY_IN_OFFICIAL_COMPUTED_OR_ACCEPTED_SCAN")
    previous = old_evidence(days, scope)
    plan = read(SCOPE/"PRODUCTION_RELEASE.json")
    scope_inputs = [metadata(Path(ref["path"]), ref["bytes"]) | {"declared_sha256": ref["sha256"]} for ref in scope["parts"]]
    complete, = [ref for ref in scope["input_controls"] if Path(ref["path"]).name == "INPUT_COMPLETE.json"]
    bound = read(OLD_NATIVE/"source_frame/BOUNDARY.json")["boundary"]
    need(bound["input_complete_sha256"] == complete["sha256"] and complete in scope["input_controls"]
         and plan["status"] == "EXPECTED_NATIVE0_BOUND_NOT_PRODUCTION_PASS" and len(scope_inputs) == 12,
         "ORIGINAL_D74_METADATA_OR_RELEASE_STATUS_CHANGED")
    migration = operator(previous["failure"])
    probe = original_probe()
    alias_created = (ROOT/"02_因子研究与量化选股").lstat().st_birthtime
    failure_mtime = (SCOPE/"native/186049_segment002/compute.exit.json").stat().st_mtime
    need(failure_mtime < alias_created, "ORIGINAL_FAILURE_MUST_PRECEDE_CURRENT_LEGACY_ALIAS_CREATION")
    migration["failed_wait_last_modified_at"] = datetime.fromtimestamp(failure_mtime, timezone.utc).isoformat()
    migration["current_legacy_alias_created_at"] = datetime.fromtimestamp(alias_created, timezone.utc).isoformat()
    need(pin(BOOK) == current_before and not blocked, "FORMAL_SCAN_MOVED_OR_FORBIDDEN_BODY_READ_ATTEMPTED")
    return {"status": "ACTUAL_B28_CURRENT_OPERATOR_PROBE_PASSED_NO_COMPUTE",
            "observed_at": datetime.now(timezone.utc).isoformat(), "scope": TASK + "/186049",
            "frozen": base, "old_execution": previous, "old_operator_with_current_public_registry": migration,
            "original_scope_probe": probe, "approved_D74_inputs_metadata_only": scope_inputs,
            "original_D74_input_complete": complete, "technical_progress_scan": current_before,
            "official_computed_or_accepted_for_exact_scope": official,
            "public_calendar_control": calendar, "actual_public_calendar_control_hash_opens": len(public_reads),
            "market_or_D74_or_old_product_body_reads": 0, "forbidden_body_attempts": blocked,
            "production_started": False, "production_lock_opened": False, "formal_credit_added": 0,
            "unvalidated": ["Current retained Parquet body hashes and byte lineage", "Current A completion of 9 blocks",
                            "Original B full structure with zero prespecified arithmetic samples",
                            "Real native parent and same-inode release under an authorized continuation"]}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))

"""PRICE77 first-read custody. Opens only named control, source-code and journal records."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
FACTOR = PROJECT / "因子研究与量化选股"
BASE = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
D74 = BASE / "D_其余63桶价量共享缓存准备_v74"
C96 = BASE / "C_技术77递归完整池准备_v96"
C98 = BASE / "C_递归77其余63桶排程准备_v98"
C99 = BASE / "C_递归77其余63桶生产入口_v99"
C100 = BASE / "C_递归77双路读取入口修复_v100"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
PARKED = HERE.with_name("recursive77_existing_endpoint_audit") / "ORIGINAL_PARKED_EXECUTION.json"
PARKED_SHA = "70de78152083541dde84038aab43ce5eda8c51412ab447de8f9a673cfab81573"
FIX_AUTH = CONTROL / "C100递归77首读前修复全范围恢复放行_v1.json"
FIX_SHA = "81d7c0629350482d27f170d662c88ba30f6a278f7fab0ec6ee19993c5fcc3c43"
OLD_AUTH = CONTROL / "C99递归77其余63桶全范围实际计算放行_v1.json"
OLD_SHA = "8d8874a038e1ff487a19dda1cfc7de9c0c55f7375a168250f99ddd67954f75f3"
ENDPOINT = "2020-12-31"
TARGETS = (4, 13, 15, 21, 28, 31, 33, 34, 37, 44, 56)
PREDECESSORS = ["Wave23", "Cross16", "Wave24", "Wave33"]
WRITE = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
ZERO = {"data_bodies_opened": 0, "production_lock_opened": False,
        "authorization_issued": False, "production_started": False, "formal_written": False}
EVENT = "C98_WORKER_STARTED "


def need(value, reason):
    if not value:
        raise ValueError(reason)


def path_for(ref):
    return (PROJECT / ref["path"]).resolve() if not Path(ref["path"]).is_absolute() else Path(ref["path"])


def guard(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "os.mkdir", "os.rename",
                                             "os.remove", "os.rmdir", "os.chmod", "os.truncate", "os.utime"}:
        raise PermissionError("PRICE77_CENSUS_READ_ONLY:" + event)
    if event == "subprocess.Popen":
        need(args[1] == ["/bin/ps", "-p", "46420,46422", "-o", "pid=,command="], "PRICE77_STATUS_ONLY")
    if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    if args[2] & WRITE or path.name.endswith(".lock"):
        raise PermissionError("PRICE77_CENSUS_WRITE_OR_LOCK_DENIED:" + str(path))
    if path.is_relative_to(PROJECT):
        need(path.suffix in {".json", ".jsonl", ".log", ".py", ".pyc"}, "PRICE77_BODY_OPEN_DENIED:" + str(path))
        if path.is_relative_to(C99 / "buckets") or path.is_relative_to(C100 / "buckets"):
            need(set(path.parts).isdisjoint({"bucket_05", "bucket_06"}), "PRICE77_OTHER_ATTEMPT_OUT_OF_SCOPE")


def control(path, expected=None):
    need(path.is_absolute() and path.resolve() == path, "PRICE77_NONCANONICAL_CONTROL:" + str(path))
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    if expected is not None:
        if isinstance(expected, str):
            need(ref["sha256"] == expected, "PRICE77_CONTROL_PIN_MOVED:" + path.name)
        else:
            need(all(ref[k] == expected[k] for k in ("bytes", "sha256"))
                 and ("path" not in expected or path == path_for(expected)),
                 "PRICE77_CONTROL_REF_MOVED:" + path.name)
    return ref, raw


def doc(path, expected=None):
    ref, raw = control(path, expected)
    return ref, json.loads(raw)


def metadata_pin(path, expected):
    need(path.resolve() == path and path.is_file(), "PRICE77_PREPARED_MEMBER_NOT_CANONICAL:" + str(path))
    st = path.stat()
    need(st.st_size == expected["bytes"] and path == path_for(expected), "PRICE77_PREPARED_MEMBER_STAT_CHANGED")
    return {"path": str(path), "device": st.st_dev, "inode": st.st_ino,
            "bytes": st.st_size, "mtime_ns": st.st_mtime_ns,
            "sha256_from_frozen_producer": expected["sha256"]}


def phase_proof():
    park_ref, parked = doc(PARKED, PARKED_SHA)
    old_ref, old = doc(OLD_AUTH, OLD_SHA)
    fix_ref, fixed = doc(FIX_AUTH, FIX_SHA)
    code_ref, code = doc(C100 / "delivery_manifest.json", fixed["delivery_manifest_sha256"])
    old_manifest_ref, _ = doc(C99 / "delivery_manifest.json", old["delivery_manifest_sha256"])
    plan_ref, plan = doc(C98 / "batch_plan.json", old["batch_plan_sha256"])
    scope_ref, scope = doc(C96 / "scope_and_readplan.json", parked["frozen_source"])
    prior_ref, prior = doc(C100 / "prior_actual_failure.json", code["members"]["prior_actual_failure.json"])
    start_ref, start = doc(C100 / "production_start_receipt.json", parked["historical_owner_spawn"])
    repair_ref, _ = control(C100 / "entry.py", code["members"]["entry.py"])
    source_ref, source = control(C98 / "bucket_run.py")
    c98_ref, c98 = doc(C98 / "delivery_manifest.json", "951af83d7e5c5bb04d3fb2798b7abccca8ae8b139d6e02036cd612b35d28e71c")
    need(source_ref["sha256"] == c98["members"]["bucket_run.py"]["sha256"]
         and source_ref["bytes"] == c98["members"]["bucket_run.py"]["bytes"], "PRICE77_C98_CODE_DRIFT")
    text = source.decode()
    i = text.index("def read_once(pin):")
    sequence = ["path=Path(pin['path'])", "opened.add(path)", "event(dict(event='STARTED',**pin))", "b=read(path)"]
    offsets = [text.index(s, i) for s in sequence]
    need(offsets == sorted(offsets), "PRICE77_C99_READ_LEDGER_ORDER_CHANGED")
    need(old["status"] == "C99_RECURSIVE77_FIXED_SEED_REMAINING_BUCKETS_RELEASED"
         and fixed["status"] == "C100_RECURSIVE77_FIXED_SEED_REMAINING_BUCKETS_RELEASED"
         and fixed["original_release"] == old_ref and old["batch_plan_sha256"] == fixed["batch_plan_sha256"] == plan_ref["sha256"]
         and plan["scope"] == scope_ref and old["caps"] == fixed["caps"] == plan["caps"]
         and old["bucket_ids"] == fixed["bucket_ids"] == list(range(1, 64))
         and old["source_reads_authorized"] is fixed["source_reads_authorized"] is old["effects_authorized"] is fixed["effects_authorized"] is False
         and old["condition_seed_fallback"] is fixed["condition_seed_fallback"] is False
         and old["output_root"] == str(C99 / "buckets") and fixed["output_root"] == str(C100 / "buckets")
         and prior["status"] == "C99_NATIVE_LANES_EXITED_BEFORE_CACHE_READ"
         and prior["bucket_attempts"] == 63
         and prior["actual_started_cache_reads"] == prior["actual_commits"] == prior["actual_output_keys"] == 0
         and start["authority_sha256"] == fix_ref["sha256"]
         and scope["date_axis"]["observation"] == parked["fixed_endpoint"] == ENDPOINT
         and (scope["expected_sources"], scope["components"]) == (77, 107),
         "PRICE77_HISTORICAL_AUTHORITY_OR_FIXED_ENDPOINT_DRIFT")
    owners = [lane["pid"] for lane in start["lanes"]]
    need(owners == [46420, 46422], "PRICE77_C100_HISTORICAL_OWNER_MISMATCH")
    proc = subprocess.run(["/bin/ps", "-p", "46420,46422", "-o", "pid=,command="],
                          capture_output=True, check=False, text=True, timeout=5)
    need(proc.returncode in (0, 1) and not proc.stderr.strip(), "PRICE77_OWNER_READBACK_FAILED")
    matches = []
    for line in proc.stdout.splitlines():
        if str(C100 / "entry.py") in line:
            matches.append(int(line.split(maxsplit=1)[0]))
    need(not matches, "PRICE77_EXISTING_C100_LANE_STILL_LIVE")
    progress_ref, progress = doc(C100 / "current_progress.json")
    refs = {"parked": park_ref, "original_c99_authority": old_ref, "original_c100_authority": fix_ref,
            "c99_manifest": old_manifest_ref, "c100_manifest": code_ref, "c100_entry": repair_ref,
            "c98_manifest": c98_ref, "c98_read_once_source": source_ref, "c98_batch_plan": plan_ref,
            "c96_scope_and_readplan": scope_ref, "c99_failure_cohort": prior_ref,
            "c100_original_start": start_ref, "c100_parked_progress": progress_ref}
    return refs, plan, scope, parked, prior, start, progress


def lane_proofs(plan, prior, start):
    lanes = []
    for idx in (0, 1):
        recorded = prior["lanes"][idx]
        fixed_lane = start["lanes"][idx]
        ref, result = doc(Path(recorded["result"]["path"]), recorded["result"])
        old_log, log = control(Path(recorded["log"]["path"]), recorded["log"])
        new_log, repair_log = control(C100 / f"production_lane_{idx}.log")
        for receipt, text in ((recorded, log), (fixed_lane, repair_log)):
            first = text.decode().splitlines()[0]
            identity = f"{EVENT}{receipt['pid']} "
            need(first.startswith(identity) and json.loads(first[len(identity):]) == plan["lanes"][idx],
                 "PRICE77_ORIGINAL_LANE_ORDER_DRIFT")
        need(recorded["index"] == fixed_lane["lane"] == idx and recorded["exit"] == 2
             and recorded["pid"] == result["pid"] and [r["bucket"] for r in result["records"]] == plan["lanes"][idx],
             "PRICE77_C99_ACTUAL_LANE_EXIT_OR_SCOPE_DRIFT")
        audited = [b for b in plan["lanes"][idx] if b in TARGETS]
        lanes.append({"lane": idx, "remaining_in_original_order": audited, "selected_first": audited[0],
                      "old_pid": recorded["pid"], "old_exit": recorded["exit"],
                      "old_result": ref, "old_log": old_log, "fixed_lane_log": new_log,
                      "fixed_historical_pid": fixed_lane["pid"], "old_records": result["records"]})
    return lanes


def verify_source(bucket):
    ordinal = bucket["bucket"]
    d74 = D74 / f"bucket_{ordinal:02d}_input_v1"
    cref, completion = doc(d74 / "INPUT_COMPLETE.json", bucket["complete"])
    iref, index = doc(d74 / "native_index.json", bucket["index"])
    mref, manifest = doc(d74 / "INPUT_DATA_MANIFEST.json", bucket["input_manifest"])
    lref, upstream = doc(d74 / "source_read_ledger.json")
    need(completion["run_id"] == index["run_id"] == manifest["run_id"] == upstream["run_id"]
         and completion["bucket"] == manifest["bucket"] == ordinal
         and manifest["schema"] == "A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1"
         and manifest["contract"] == "D74_SHARED_BASE_QUOTE_INPUT_V1"
         and manifest["input_complete"] == cref
         and manifest["no_fallback_to_source"] and manifest["source_body_read_once"]
         and completion["status"] == manifest["status"] == "D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA"
         and completion["observations"] == manifest["prepared_observation_rows"]
         and index["accepted_range"][0] == "1997-12-31" and index["accepted_range"][1] >= ENDPOINT
         and not index["blocking_input_issues"] and not index["native_coverage_unresolved"]
         and index["base_clock_inconsistency_rows"] == index["duplicate_native_date_rows"] == index["unknown_assumed_clocks"] == 0
         and upstream["original_vendor_archive_opens"] == upstream["legacy_B5_or_overlay_opens"] == 0,
         "PRICE77_D74_INPUT_COMPLETION_OR_REUSE_CONTRACT_DRIFT")
    permitted = {one["facts"]["path"]: one for one in completion["source_groups"] if one.get("facts")}
    targets = {r["native"]: r for r in bucket["targets"]}
    checked_parts = []
    bound_frames = set()
    for entry in bucket["parts"]:
        pin = entry["pin"]
        path = path_for(pin)
        need(path.parent == d74 / "parts", "PRICE77_WRONG_PREPARED_PART_OWNER")
        producer = permitted[str(path)]
        need(producer["facts"] == pin, "PRICE77_D74_PREPARED_PART_PIN_DRIFT")
        commit_ref, commit = doc(path.with_suffix(".commit.json"), producer["commit"])
        stat = metadata_pin(path, pin)
        need(commit["facts"] == pin and commit["run_id"] == completion["run_id"]
             and commit["rows"] == producer["rows"] and commit["typed_roundtrip"] is True
             and commit["one_row_group_per_native"] is True, "PRICE77_D74_IMMUTABLE_COMMIT_DRIFT")
        for frame in entry["frames"]:
            native = frame["native"]
            key = (frame["source_group"], frame["cache_rg"])
            want = {"cache_row_group": frame["cache_rg"], "day_start": frame["day_start"],
                    "day_end": frame["day_end"], "hash": frame["frame_hash"], "rows": frame["rows"]}
            matched, = [row for row in index["observations"][str(native)]["windows"]
                        if row["source_group"] == key[0] and row["cache_row_group"] == key[1]]
            need(key not in bound_frames and native in targets and list(key) in targets[native]["frames"]
                 and commit["source_group"] == key[0] and commit["records"][str(native)] == want
                 and matched == want | {"part_sha256": pin["sha256"], "path": str(path), "source_group": key[0]}
                 and frame["day_start"] <= ENDPOINT,
                 "PRICE77_D74_FRAME_METADATA_OR_ENDPOINT_DRIFT")
            bound_frames.add(key)
        checked_parts.append({"frozen_body_reference": pin, "part_commit": commit_ref,
                              "observed_stat": stat, "target_frame_count": len(entry["frames"])})
    need(bound_frames == {tuple(key) for row in targets.values() for key in row["frames"]}
         and len(bound_frames) == bucket["frames"],
         "PRICE77_D74_CARRIER_FRAME_COVERAGE_DRIFT")
    return {"complete": cref, "index": iref, "input_manifest": mref, "prior_upstream_source_read_ledger": lref,
            "original_producer_status": completion["status"], "observations": completion["observations"],
            "readiness": "PINNED_PREPARED_PARTS_AND_NATIVE_INDEX_MATCH_METADATA_ONLY",
            "prepared_parts": checked_parts, "source_body_reopened": False}


def expected_key_digest(sources, targets):
    digest = sha256()
    for native in targets:
        for source in sources:
            for component in source["components"]:
                key = [source["source_id"], ENDPOINT, f"SHARADAR:{native}", component]
                digest.update(json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
    return digest.hexdigest()


def check_bucket(k, plan, scope, parked, progress, lanes, original_auth):
    batch, = [row for row in plan["buckets"] if row["bucket"] == k]
    s = scope["buckets"][k]
    parked_record, = [row for row in parked["buckets"] if row["bucket"] == k]
    monitor, = [row for row in progress["buckets"] if row["bucket"] == k]
    lane = lanes[batch["lane"]]
    terminal, = [row for row in lane["old_records"] if row["bucket"] == k]
    old = C99 / "buckets" / f"bucket_{k:02}"
    fixed = C100 / "buckets" / f"bucket_{k:02}"
    failure_ref, failure = doc(old / "run1_failure.json", parked_record["old_failure"])
    started_ref, started = doc(old / "run1/started.json")
    empty_ref, empty = control(old / "run1/read_ledger.jsonl")
    message = 'NameError("name \'Path\' is not defined")'
    frames = [row["native"] for row in s["targets"]]
    permits = [part["pin"] for part in s["parts"]]
    key = expected_key_digest(scope["sources"], frames)
    need(k == s["bucket"] and s["expected_keys"] == batch["keys"] == parked_record["planned_keys"] == len(frames) * 107
         and frames == batch["ids"] == sorted(set(frames))
         and all(native % 64 == k for native in frames)
         and all(row["start"] == "1997-12-31" and row["end"] == ENDPOINT for row in s["targets"])
         and key == s["key_sha256"] == batch["key_sha256"]
         and permits == batch["authorized_parts_candidate"]
         and sum(row["bytes"] for row in permits) == s["encoded_bytes_upper"] == batch["encoded_bytes"],
         "PRICE77_EXACT_SOURCE_AND_BUCKET_KEY_UNION_DRIFT")
    need(failure["error"] == terminal["error"] == message
         and terminal["status"] == "FAILED_RETAINED_NO_CACHE_REOPEN"
         and 'line 32, in read_once' in failure["traceback"] and "path=Path(pin['path'])" in failure["traceback"]
         and failure["authority"] == started["release"] == original_auth["sha256"]
         and failure["pid"] == started["pid"] == lane["old_pid"]
         and failure["bucket"] == k and failure["resume"] is started["resume"] is False
         and empty == b"" and sorted(path.name for path in (old / "run1").iterdir()) == ["read_ledger.jsonl", "started.json"],
         "PRICE77_C99_CAN_NO_LONGER_PROVE_FAILURE_BEFORE_FIRST_BODY")
    need(parked_record["state"] == "NO_FIXED_RUN_AFTER_READ_ENTRY_REPAIR" and monitor["status"] == "PENDING"
         and monitor["lane"] == lane["lane"] and monitor["keys_expected"] == batch["keys"]
         and monitor["cache_starts"] == monitor["cache_returned"] == monitor["native_files_seen"] == 0
         and monitor["window_persisted"] is monitor["oracle_persisted"] is False
         and not fixed.exists() and not fixed.is_symlink(), "PRICE77_FIXED_RUN_ORIGINAL_READ_POTENTIALLY_PRESENT")
    current = verify_source(s)
    need(not fixed.exists() and empty_ref == control(old / "run1/read_ledger.jsonl")[0],
         "PRICE77_OUTPUT_OR_OLD_READ_LEDGER_CHANGED_DURING_CHECK")
    return {"bucket": k, "lane": batch["lane"], "original_lane_position": plan["lanes"][batch["lane"]].index(k) + 1,
            "target_natives": len(frames), "keys": batch["keys"], "frozen_key_sha256": key,
            "bytes_planned_first_consumer_pass": batch["encoded_bytes"],
            "c99": {"failure": failure_ref, "started_before_read": started_ref, "read_ledger": empty_ref,
                    "read_started": 0, "read_returned": 0, "before_first_cache_body_proved": True},
            "c100": {"monitor_status": monitor["status"], "cache_starts": 0, "cache_returns": 0,
                     "fixed_original_root": str(fixed), "physical_output_present": False,
                     "retained_window_present": False},
            "d74": current, "route": "CANDIDATE_FIRST_PASS_OF_PREPARED_CACHE_ONLY",
            "old_window_resume_allowed": False}


def run():
    sys.addaudithook(guard)
    refs, plan, scope, parked, prior, start, progress = phase_proof()
    lanes = lane_proofs(plan, prior, start)
    rows = {k: check_bucket(k, plan, scope, parked, progress, lanes, refs["original_c99_authority"]) for k in TARGETS}
    first = [rows[lane["selected_first"]] for lane in lanes]
    need([x["bucket"] for x in first] == [28, 31], "PRICE77_CURRENT_UNREAD_LANE_HEADS_CHANGED")
    all_parts = [part["frozen_body_reference"]["path"] for row in rows.values() for part in row["d74"]["prepared_parts"]]
    need(len(all_parts) == len(set(all_parts)) == 120, "PRICE77_UNREAD_INPUT_SHARED_BETWEEN_BUCKETS")
    rejected_cli = {"original_resume_bucket": "REQUIRES_EXISTING_OWNED_WINDOW_NO_FIRST_READ",
                    "original_full_lane": "INCLUDES_OLD_WORK_OUTSIDE_SELECTED_BATCH"}
    candidate = {"endpoint": ENDPOINT, "prior_required": PREDECESSORS, "selection": [r["bucket"] for r in first],
                 "members": [{key: r[key] for key in ("bucket", "lane", "keys", "original_lane_position",
                              "frozen_key_sha256", "bytes_planned_first_consumer_pass")} for r in first],
                 "structure_keys": sum(r["keys"] for r in first),
                 "prepared_objects": sum(len(r["d74"]["prepared_parts"]) for r in first),
                 "prepared_bytes": sum(r["bytes_planned_first_consumer_pass"] for r in first),
                 "caps_from_original": plan["caps"], "prepares_once_per_bucket": 1,
                 "raw_vendor_body_opens_allowed": False, "narrow_runtime_only_under_new_coordinator_order": True,
                 "requires_real_wait_for_each_bucket": True, "outcome_readback_needs_independent_arithmetic": True,
                 "original_cli_limits": rejected_cli}
    need(control(PARKED, PARKED_SHA)[0] == refs["parked"], "PRICE77_PARKED_SCOPE_MOVED_WHILE_READING")
    return dict(status="PRICE77_ELEVEN_FIRST_PREPARED_READ_CANDIDATES_METADATA_VERIFIED",
                endpoint=scope["date_axis"], fixed_profile=plan["profile"], references=refs,
                lanes=[{key: val for key, val in lane.items() if key != "old_records"} for lane in lanes],
                buckets=list(rows.values()), original_c99_c100_consumption_proof="11 buckets with no first prepared-body read in these runs",
                d74_history="existing prepared D74 cache with historical clean-source ledger; numeric values not opened here",
                totals={"buckets": len(rows), "structure_keys": sum(x["keys"] for x in rows.values()),
                        "parts": len(all_parts), "bytes": sum(x["bytes_planned_first_consumer_pass"] for x in rows.values())},
                first_candidate=candidate, **ZERO)


if __name__ == "__main__":
    need(sys.flags.optimize == 0 and len(sys.argv) == 1, "PRICE77_READ_ONLY_METADATA_CENSUS_ONLY")
    print(json.dumps(run(), ensure_ascii=False, indent=2))

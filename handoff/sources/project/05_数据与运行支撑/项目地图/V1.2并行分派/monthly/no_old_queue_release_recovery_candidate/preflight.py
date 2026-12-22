"""Inspect the exact 39/2010 frozen route and replay its original metadata front."""
from collections import Counter
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
ROOT = LANES.parents[2]
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
GC = GOAL / "month61_gc_execution_v1"
FRESH = GOAL / "month61_fresh571_parallel_v1"
CENSUS = MONTHLY / "daily_month_next_after_wave27_preview/NO_OLD_QUEUE_RELEASE_METADATA_CENSUS.json"
INVENTORY = PIPE / "month61_autonomous_v1/inventory_v2.json"
LOCK = LANES / "v12-heavy.lock"
SCOPE, BUCKET, YEAR = "month61.39.2010", 39, 2010
ORACLE_HOME = GOAL / "month61_remaining_preparation/bucket_39"
B101 = ORACLE_HOME / "EXPECTED_READY.json"
PILOT = HERE / SCOPE
AXIS = FACTOR / ("研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/"
                 "A_正式月度61网格与列式原型_v66/eligibility_axes.npz")
OLD_LANE = FRESH / "lane_leases/lane1.lock"
OLD_GC_QUEUE = GC / "queue.lock"
CENSUS_SHA = "6f2521fa226b16ccb678ec9ebe3b25a3c7d6da6e2c82413f05feeb03f3d4729b"
W7_RUN = MONTHLY / "wave7/run.py"
W7_RUN_SHA = "f076d106302bd285192a604166cc2435ed631233d90466ab48e709724399a043"
W7_ENTRY_SHA = "3f2c46aa00517dff5ba421d986e5314bddc5e9f5936baf30095be302aadd8e08"
FRESH_SHA = "25ddc238fbb120f1d9d0e4f2bfe6b51dd024ec63da1e9b041eb0acd676811b62"
PREPARE_SHA = "f17e5d08603388c729129b850e15f83b1002da75e5b7e4875537925b411fcb43"
RECOVERY_SHA = "c920f2c761d028ce52590abda7155a53ce736eee12db7e6dec9f523e655786e3"


def need(value, reason):
    if not value:
        raise ValueError(reason)


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def exact(ref, path=None):
    path = Path(ref["path"]) if path is None else path
    need(path.resolve() == path and ref == pin(path), "FROZEN_CONTROL_BYTES_OR_OWNER_DRIFT:" + str(path))
    return read(path)


def load(path, digest, name):
    raw = path.read_bytes()
    need(path.resolve() == path and sha256(raw).hexdigest() == digest, "ORIGINAL_SOURCE_PIN_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def readonly():
    opens = Counter()

    def audit(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "sqlite3.connect"}:
            raise PermissionError("ONLY_OFFLINE_METADATA_WITHOUT_LOCK_OR_SQLITE_ACCESS:" + event)
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        bits = args[2] or 0
        need(path.suffix != ".lock" and path != LOCK, "LOCK_BODY_ACCESS_FORBIDDEN:" + str(path))
        need(not bits & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC),
             "METADATA_PREVIEW_WRITE_FORBIDDEN:" + str(path))
        if path.suffix.lower() in {".parquet", ".npz", ".npy", ".sqlite", ".sqlite3", ".db", ".csv",
                                   ".gz", ".zst", ".zip", ".arrow", ".feather"}:
            need(path == AXIS, "ONLY_FROZEN_ELIGIBILITY_BINARY_ALLOWED:" + str(path))
            opens[str(path)] += 1
    sys.addaudithook(audit)
    return opens


def active_original_identity(pid, identity, process_identity):
    return process_identity(pid) == tuple(identity)


def openers(path):
    if not path.is_file():
        return []
    proc = subprocess.run(["/usr/sbin/lsof", "-nP", "-Fp", str(path)], capture_output=True,
                          text=True, timeout=12, check=False)
    pids = sorted({int(row[1:]) for row in proc.stdout.splitlines() if row.startswith("p")})
    need(proc.returncode in (0, 1) and not proc.stderr.strip() and bool(pids) == (proc.returncode == 0),
         "OLD_LEASE_DESCRIPTOR_READ_UNAVAILABLE:" + str(path))
    return pids


def old_route(plan, original):
    d = FRESH / "ROOT_lane1_DISPATCH.json"
    start, = (FRESH / "attempts").glob("lane1_*_36778/STARTED.json")
    start38, = (FRESH / "attempts/bucket_38").glob("*_36778/STARTED.json")
    check = GOAL / "month61_remaining_native/native_state/attempts/month61.38.2025/check-001"
    launched = check / "worker_launched.json"
    native = read(launched)
    dispatch, started = read(d), read(start)
    route = dispatch["lane"]
    pids = [started["pid"], native["pid"]]
    observed = subprocess.run(["/bin/ps", "-ww", "-o", "pid,ppid,pgid,stat,lstart,command", "-p", ",".join(map(str, pids))],
                              capture_output=True, text=True, check=False)
    need(observed.returncode in (0, 1), "ORIGINAL_LANE_PS_FAILED")
    actual = {int(line.split()[0]): line.strip() for line in observed.stdout.splitlines()[1:]}
    result = FRESH / "lane_results/lane1.json"
    rows = read(result)
    lane_live = active_original_identity(started["pid"], started["identity"], original.process_identity)
    check_live = active_original_identity(native["pid"], (native["pgid"], native["start_identity"]), original.process_identity)
    need(route == started["lane"] == next(l for l in plan["lanes"] if BUCKET in l["buckets"])
         and dispatch["pid"] == started["pid"] == read(start38)["pid"] and route["buckets"][3:5] == [38, 39]
         and [row["bucket"] for row in rows] == [26,28,29], "EXACT_HISTORICAL_ROUTING_CUTOFF_DRIFT")
    records = {str(path): openers(path) for path in (OLD_GC_QUEUE, OLD_LANE, FRESH / "bucket_leases/bucket_38.lock",
        FRESH / "bucket_leases/bucket_39.lock", GC / "scope_leases/month61.38.2025.lock", GC / f"scope_leases/{SCOPE}.lock")}
    stopped = lane_live and check_live and all(pid in actual and actual[pid].split()[3].startswith("T") for pid in pids)
    check_tail = check / "exit.json"
    lane_tail = start.with_name("TERMINAL.json")
    return {"old_root_dispatch": pin(d), "old_scope_selected_in_lane": route, "old_lane_start": pin(start),
            "old_bucket38_start": pin(start38), "old_bucket38_2025_check_launch": pin(launched),
            "old_lane_complete_or_deferred_receipt": pin(result), "persisted_bucket_rows": [row["bucket"] for row in rows],
            "old_router_identity_still_present": lane_live, "old_check_identity_still_present": check_live,
            "old_lane_and_38_2025_check_currently_stopped": stopped, "process_observations": list(actual.values()),
            "observed_legacy_lease_openers": records, "lane_terminal": pin(lane_tail) if lane_tail.is_file() else None,
            "bucket38_check_terminal": pin(check_tail) if check_tail.is_file() else None,
            "bucket39_attempt_started": (FRESH / "attempts/bucket_39").exists()}


def collect():
    census_ref = pin(CENSUS)
    need(census_ref["sha256"] == CENSUS_SHA, "ORIGINAL_288_CENSUS_PIN_DRIFT")
    census = exact(census_ref)
    need(census["first_in_frozen_order"] == SCOPE and (census["scopes"], census["keys"]) == (288, 8496690),
         "EXPECTED_288_FROZEN_PLAN_RANGE")
    sys.path.insert(0, str(GC))
    fresh = load(FRESH / "run.py", FRESH_SHA, "_actual_original_fresh571_scope_front")
    original = fresh.M
    plan, manifest = fresh.manifest()
    manifest_row, = (job for job in manifest["jobs"] if job["scope"] == SCOPE)
    ordered, = (j for j in plan["jobs"] if j["scope"] == SCOPE)
    need(manifest_row == ordered and ordered["node"] == census["records"][SCOPE]["gc_node"],
         "EXACT_GC_AND_FRESH571_PHYSICAL_PLAN")
    old_node, logical = original.job(SCOPE)
    metadata_only_front = fresh.front([ordered])
    native = original.supervisor(SCOPE, old_node)
    entry_shape, edits = fresh.bucket_main(BUCKET, [ordered], manifest)
    need(metadata_only_front == [{"scope": SCOPE, "status": "FRESH_ORIGINAL_FRONT_PASS"}]
         and callable(native.phase) and callable(native.stop) and callable(entry_shape) and len(edits) == 4,
         "ORIGINAL_39_2010_NO_NATIVE_FRONT_REFUSED")
    owner = old_route(plan, original)
    other = {row["scope"]: lane["id"] for lane in plan["lanes"] for row in plan["jobs"]
             if int(row["scope"].split(".")[1]) in lane["buckets"]}
    distribution = Counter(other[s] for s in census["records"])
    legacy = load(MONTHLY / "wave2/resume_monthly.py", RECOVERY_SHA, "resume_monthly")
    absent = [str(p) for p in legacy.historical_paths(SCOPE) if not os.path.lexists(p)]
    need(len(absent) == len(legacy.historical_paths(SCOPE)) and not owner["bucket39_attempt_started"],
         "EXACT_UNOWNED_39_2010_OUTPUT_OR_ROUTE_MOVED")
    candidate, row, original_preflight = legacy.prepare(PILOT, SCOPE, owner, persist=False)
    sys.path.insert(0, str(MONTHLY / "wave10"))
    sys.path.insert(0, str(MONTHLY / "wave7"))
    adapter = load(MONTHLY / "wave7/entry.py", W7_ENTRY_SHA, "_original_month61_exact_annual_binding")
    builder = load(MONTHLY / "wave16/prepare_month.py", PREPARE_SHA, "_original_month61_metadata_readset")
    need(pin(W7_RUN)["sha256"] == W7_RUN_SHA, "ORIGINAL_EXACT_READSET_FUNCTION_DRIFT")
    builder.SCOPE, builder.BUCKET, builder.YEAR = SCOPE, BUCKET, YEAR
    readset = builder.controlled_readset(W7_RUN, candidate, row, PILOT, adapter)
    readset["native_date_caps"] = {str(k): v for k,v in readset["native_date_caps"].items()}
    ready = exact(census["records"][SCOPE]["B"], B101)
    bounds = readset["frozen_B_states"]
    need(bounds == ready["years"][str(YEAR)]
         and (bounds["full_keys"], bounds["sample_keys"]) == (34587, 1464)
         and bounds["states"] == {"FINITE":1057,"HELD":31,"SOURCE_NULL":376}
         and sum(p["keys"] for p in readset["expected_parts"].values()) == 34587
         and readset["scope"] == SCOPE and readset["effects"] is False, "EXACT_ORIGINAL_B101_39_2010_CONTRACT")
    old_scope_audit = GOAL / "month61_gc_continuation_scope_audit_v1/SCOPE_AUDIT.json"
    rank = next(i+1 for i,j in enumerate(manifest["jobs"]) if j["scope"] == SCOPE)
    formal = original_preflight["baseline"]
    need(all(pin(Path(formal[k]["path"])) == formal[k] for k in ("events","progress")), "FORMAL_MOVED_RETRY")
    result = {"status": "ORIGINAL_39_2010_ANNUAL_BINDING_AND_B101_METADATA_VERIFIED_WAIT_CURRENT_ROUTE_RELEASE",
        "scope": SCOPE, "original_root_fresh571_front": metadata_only_front, "gc_scope_audit": pin(old_scope_audit),
        "old_gc_ordinal": rank, "old_fresh571_ordinal": plan["jobs"].index(ordered)+1, "old_gc_node": ordered["node"],
        "frozen_logical_task_identity": logical["identity"], "fresh_runtime_identity": old_node["identity"],
        "annual_frozen_contract": {"keys": bounds["full_keys"], "fixed_B_samples": bounds["sample_keys"], "states": bounds["states"],
                               "historical_route": row["route"],"overlay_keys":row["overlay_keys"],"B":pin(B101)},
        "native_original_code_and_route": owner, "no_existing_original_output_or_state": absent,
        "observed_current_month_axis": formal["axis"], "original_288_census": census_ref,
        "backlog_by_planned_lane": dict(sorted(distribution.items())), "issuer_chat_authorization_required_now": True,
        "no_raw_vendor_or_prepared_or_B_payload_body_opened": True, "production_lock_opened": False,
        "production_started": False, "formal_written": False}
    return result, candidate, readset


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    audit = readonly()
    need(sys.argv[1:] in ([], ["--plan"]), "READ_ONLY_METADATA_OR_EXACT_PRIVATE_PLAN_JSON")
    result, node, readset = collect()
    result["allowed_frozen_control_body_reads"] = dict(audit)
    result["annual_readset"] = {"prepared_payloads": len(readset["prepared_payloads"]),
        "prepared_frames": len(readset["prepared_frames"]), "public_references": len(readset["public_references"]),
        "B_payloads": len(readset["B_payloads"]), "output_parts": len(readset["expected_parts"]),
        "authorized_native_ids": len(readset["native_date_caps"]),
        "encoded_plus_decoded_upper_bytes": readset["exact_annual_row"]["base_encoded_plus_decoded_upper_bytes"]}
    if sys.argv[1:] == ["--plan"]:
        result["plan"] = node
        result["readset"] = readset
    print(json.dumps(result, ensure_ascii=False, indent=2))

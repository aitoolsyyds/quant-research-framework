"""Read the original TECH265 planning and expectation metadata for the middle years."""
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROOT = next(p for p in HERE.parents if p.name == "量化研究")
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
HISTORY = GOAL / "technical_full_history_scope_v1"
INVENTORY = GOAL / "technical_remaining_buckets_scope_v1"
GENERIC = GOAL / "technical_generic_scope_execution_v2"
EXPECTED = GOAL / "technical_generic_expected_eight_queue_v1"
BOOK = FACTOR / "技术265进度统计/技术265进度_当前.json"
AUTHORITY = FACTOR / "中控/新中控接手_2026-12-01/PRICE265首次真实验收方法与输入采用_v1.json"
allow_roster = set()
opened_catalogs = set()


def guard(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
        raise PermissionError("PREFLIGHT_ONLY")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("PREFLIGHT_CANNOT_WRITE:" + str(path))
        if path.suffix in {".lock", ".parquet", ".csv", ".zip", ".gz", ".npy", ".npz", ".arrow"} and path not in allow_roster:
            raise PermissionError("PREFLIGHT_NO_UNAPPROVED_BODY_OR_LOCK:" + str(path))
        if path in allow_roster:
            opened_catalogs.add(str(path))


sys.addaudithook(guard)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def bounded(path):
    require(path.resolve() == path and path.is_file() and path.stat().st_size < 32 << 20, "EXACT_BOUNDED_METADATA:" + str(path))
    return path.read_bytes()


def fingerprint(path, data):
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def pinned(path):
    return fingerprint(path, bounded(path))


def read(path):
    return json.loads(path.read_bytes())


def checked(ref, directory=ROOT):
    path = Path(ref["path"])
    require(path.is_relative_to(directory), "EXACT_PIN_DIRECTORY:" + str(path))
    data = bounded(path)
    require(fingerprint(path, data) == ref, "EXACT_PIN_DRIFT:" + str(path))
    return json.loads(data)


def dates_digest(dates):
    return sha256(json.dumps(dates, separators=(",", ":")).encode()).hexdigest()


def frozen(bucket, year):
    lane = GOAL / "technical_generic_execution_queue_v1" / f"lane_{bucket % 2}/QUEUE.json"
    scopes = read(lane)["scopes"]
    position, entry = next((i + 1, row) for i, row in enumerate(scopes) if (row["bucket"], row["year"]) == (bucket, year))
    ident = f"tech265.{bucket:02}.{year}"
    plan, = (item for item in read(GENERIC / "PLAN.json")["scopes"] if (item["bucket"], item["year"]) == (bucket, year))
    history, = (row for row in read(HISTORY / "BUCKET_YEAR_SCOPE.json")["rows"] if row["scope_id"] == ident)
    inventory = checked(entry["inventory_scope"], INVENTORY)
    year_plan = checked(history["year_scope"], HISTORY)
    original = {j["native"]: j for j in year_plan["jobs"] if j["native"] % 64 == bucket}
    require(entry == plan and inventory["status"] == "READY_METADATA_ONLY" and entry["registered"] is False
            and original == {j["native"]: j for j in inventory["jobs"]}
            and len(original) == entry["natives"] and sum(j["component_keys"] for j in original.values()) == history["keys"] == entry["keys"],
            "FROZEN_ORIGINAL_QUEUE_SCOPE_DRIFT:" + ident)
    fixed = checked(inventory["prespecified"], INVENTORY)
    require(fixed["sample_cases"] == entry["sample_cases"] == 4 * len(fixed["samples"]), "FROZEN_FIXED_EXPECTATIONS_DRIFT")
    return {"scope": ident, "queue": pinned(lane), "queue_position_1based": position, "entry": entry, "year_pin": history["year_scope"],
            "inventory": inventory, "fixed": fixed, "natives": original}


def seat(scope, native):
    job = scope["natives"][native]
    coords = [r for r in scope["fixed"]["samples"] if r["native"] == native]
    days = job["observations"]
    return job | {"frozen_numeric_state_clock_cases": 4 * len(coords), "sample_days": [r["day"] for r in coords],
                  "blocks": (days + 3) // 4, "max_A_segments": (((days + 3) // 4) + 11) // 12}


def primary_window(scope, native):
    import numpy as np

    meta = scope["inventory"]
    rotor = Path(meta["qualification_array"]["path"]).resolve()
    require(rotor.name == "roster.npz" and rotor.parent.name == "2014" and
            rotor.is_relative_to(FACTOR) and "real_daily_qualification_remaining15_v1" in rotor.parts, "EXACT_C136_ROSTER")
    allow_roster.add(rotor)
    roster_bytes = bounded(rotor)
    require(fingerprint(rotor, roster_bytes) == meta["qualification_array"], "C136_ROSTER_DRIFT")
    index = checked(meta["qualification_index"], rotor.parent)
    with np.load(io.BytesIO(roster_bytes), allow_pickle=False) as z:
        ids = list(z["native"])
        require(ids.count(native) == 1 and z["date"].tolist() == [r["decision_session"] for r in index["appointments"]],
                "C136_AXIS_CHANGED")
        column = z["state"][:, ids.index(native)]
        days = [r["observation_session"] for r, i in zip(index["appointments"], column, strict=True) if i == 1]
    claim = seat(scope, native)
    require(days == sorted(set(days)) and (len(days), dates_digest(days)) == (claim["observations"], claim["observation_dates_sha256"])
            and set(claim["sample_days"]).issubset(days), "C136_OBSERVATION_DATE_DRIFT")
    carrier = checked(scope["entry"]["carrier_binding"], GENERIC)
    index = checked(carrier["native_index"])
    market = {r["path"]: r for r in carrier["parts"]}
    windows = [row for row in index["observations"][str(native)]["windows"] if row["day_start"] <= days[-1]]
    require(windows and all(row["path"] in market and row["part_sha256"] == market[row["path"]]["sha256"]
                           and Path(row["path"]).stat().st_size == market[row["path"]]["bytes"] for row in windows),
            "D74_ORIGINAL_WINDOW_METADATA_DRIFT")
    contract = checked(carrier["input_contract"])
    require(contract["base_only"] and not contract["overlay_namespace_2_used"], "D74_SOURCE_CONTRACT_MISMATCH")
    return claim | {"first": days[0], "last": days[-1], "qualification_array": meta["qualification_array"],
                    "qualification_index": meta["qualification_index"], "d74": scope["entry"]["carrier_binding"],
                    "d74_path_size_and_commit_pins_only": [market[r["path"]] for r in windows],
                    "first_prepared_window": min(row["day_start"] for row in windows), "calendar": carrier["calendar"],
                    "prepared_cache_consumer_certified": carrier["consumer_certified"],
                    "publication_time_basis": contract["assumed_model_id"]}


def prior_expected(scope):
    year, bucket = scope["entry"]["year"], scope["entry"]["bucket"]
    retained = EXPECTED / f"RESULT_{year}.json"
    old = read(retained)
    root = read(EXPECTED / "ROOT_EIGHT_EXPECTATIONS_ACCEPTANCE.json")
    root_row, = (r for r in root["rows"] if r["year"] == year)
    owner = Path(scope["entry"]["write_path"])
    require(root["production_started"] is False and root["formal_credit"] == 0 and
            (old["year"], old["bucket"], old["keys"], old["samples"], old["production_calls"]) ==
            (year, bucket, scope["entry"]["keys"], scope["entry"]["sample_cases"], 0)
            and root_row["expected"] == old["expected"] and root_row["release"] == old["release"], "EXACT_RETAINED_ORACLE_CHAIN")
    phase, launch = checked(old["exit"], owner), checked(old["launch"], owner)
    require(phase["source"] == "OWN_SUBPROCESS_WAIT" and type(phase["native_exit"]) is int and phase["native_exit"] == 0
            and phase["reason"] is None and phase["pid"] == launch["pid"] == root_row["native_pid"]
            and phase["identity"] == launch["identity"], "EXACT_RETAINED_ORACLE_PARENT_WAIT")
    released = checked(old["release"], owner)
    oracle = checked(old["expected"], owner)
    reads = checked(old["readset"], owner)
    targets = read(owner / "TARGETS.json")
    original = read(owner / "PRESPECIFIED_READY.json")
    expected_spec = pinned(owner / "PRESPECIFIED_READY.json")
    require(released["expected_exit"] == old["exit"] and old["expected"] in released["pins"]
            and oracle["before_production"] is True and oracle["year"] == year and oracle["bucket"] == bucket
            and oracle["read_ledger"] == old["readset"] and oracle["target_sha256"] == targets["target_sha256"]
            and oracle["prespecified"] == expected_spec and original["samples"] == scope["fixed"]["samples"]
            and targets["target_sha256"] == scope["fixed"]["target_sha256"] and reads["raw_archive_opens"] == reads["producer_output_opens"] == 0,
            "EXACT_RETAINED_ORACLE_BODY_OR_TARGET_BINDING")
    sample_rows = oracle["expected_rows"] + oracle["stc_expected_rows"]
    require(len(sample_rows) == old["samples"] and len({tuple(r["key"]) for r in sample_rows}) == len(sample_rows),
            "INDEPENDENT_KEY_REPETITION_OR_DRIFT")
    first = min(scope["natives"])
    first_with_sample = min(int(r["key"][1].split(":")[1]) for r in sample_rows)
    first_with_value = min(int(r["key"][1].split(":")[1]) for r in sample_rows if r["state"] == "FINITE")

    def representative(native):
        own = [r for r in sample_rows if r["key"][1] == f"SHARADAR:{native}"]
        states = {status: sum(r["state"] == status for r in own) for status in sorted({r["state"] for r in own})}
        return seat(scope, native) | {"frozen_states": states}
    return {"scope": scope["scope"], "old_expected_result": pinned(retained), "old_expected_pid": phase["pid"],
            "old_expected_wait": old["exit"], "old_expected_wall_seconds": phase["seconds"],
            "old_sample_universe": old["samples"], "old_raw_vendor_reads": reads["raw_archive_opens"],
            "old_quote_container_reads": reads["quote_container_opens"], "old_quote_bytes": reads["quote_bytes"],
            "first_in_original_native_queue": seat(scope, first),
            "earliest_with_actual_frozen_expectation": representative(first_with_sample),
            "earliest_with_actual_finite_expectation": representative(first_with_value)}


def output_metadata_for(year, natives):
    names = {str(n) for n in natives}
    roots = [str(FACTOR), str(HERE.parents[1])]
    args = ["rg", "--files", "--hidden", *roots, "-g", "READY.json", "-g", "COMMIT.json"]
    for native in natives:
        args += ["-g", f"CHECK_{native}.json"]
    result = subprocess.run(args, capture_output=True, check=True, text=True, timeout=15)
    matched = []
    for line in result.stdout.splitlines():
        path = Path(line)
        tokens = set(part for frag in path.parts[-14:] for part in frag.replace("-", "_").replace(".", "_").split("_"))
        if year in tokens and tokens.intersection(names):
            matched.append(line)
    return {"matching_paths": sorted(matched), "searched_artifact_scope": roots,
            "interpretation": "Observed path inventory only. No year credit without matching actual A/B."}


def main():
    require(sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 1, "ISOLATED_READONLY_PREFLIGHT_ONLY")
    earliest = frozen(0, "2014")
    alt = frozen(2, "2014")
    first = primary_window(earliest, min(earliest["natives"]))
    retained = prior_expected(alt)
    outside = [seat(frozen(0,"2014"),124352), seat(frozen(2,"2018"),193922), seat(frozen(2,"2018"),116482),
               seat(frozen(2,"2023"),193922), seat(frozen(2,"2023"),640514)]
    later_expected = prior_expected(frozen(2, "2018"))
    report_pin = pinned(BOOK)
    report = checked(report_pin)
    computed_years = sorted({r["year"] for r in report["computed_rows"]})
    inventory = output_metadata_for("2014", [first["native"], 119298, 187458, 193922])
    blocked44 = GOAL / "technical_bucket44_future_year_queue_v2/lane_0/scopes/tech265.44.2014/FAILED.json"
    require(read(blocked44)["status"] == "SCOPE_FAILURE_PRESERVED", "ORIGINAL_44_FAILURE_DRIFT")
    permit = read(AUTHORITY)
    require(permit["status"] == "ADOPTED_METHOD_AND_BOUNDED_INPUTS_FOR_LOCAL_PROGRAM_VALIDATION"
            and permit["new_full_production_enabled"] is False, "ORIGINAL_2014_RUN_AUTHORITY_REVIEW_REQUIRED")
    cap = {"original_phase_group_rss": 1 << 30, "threads": 2, "block_days": 4, "max_blocks_per_A_segment": 12,
           "per_phase_timeout_seconds": 7200, "per_phase_log_cap_bytes": 16 << 20,
           "adapter_max_product_bytes": 256 << 20, "historical_permission_output_bytes": permit["caps"]["output_bytes"],
           "disk_reserve_bytes": 8 << 30, "observed_local_free_bytes": shutil.disk_usage(HERE).free}
    require("2014" not in computed_years and not inventory["matching_paths"], "ACTUAL_OWNER_CHANGED_REVIEW_AND_REUSE_FIRST")
    require(not Path(earliest["entry"]["write_path"]).exists(), "EARLIEST_OWNER_NOW_EXISTS_REVIEW_AND_REUSE")
    require(pinned(BOOK) == report_pin, "LIVE_REPORT_CHANGED_RETRY_READONLY")
    source_pack = HERE.parent / "production_receipt_pack_candidate/recovered-pair-f44o8myr/PAIR_STORAGE_AND_ORIGINAL_RESTORE_READBACK.json"
    pack = checked(pinned(source_pack))
    require((pack["keys"], pack["immutable_restored_members"], pack["formal_coverage_added"]) == (159264, 1016, 0),
            "ACTUAL_PRIOR_ARCHIVE_SCOPE_DRIFT")
    remaining = report["denominator"]["keys"] - report["calculation_complete"]["keys"]
    media = {"available_above_reserve_bytes": cap["observed_local_free_bytes"] - cap["disk_reserve_bytes"],
             "remaining_frozen_keys": remaining,
             "observed_upper_budget_bytes_per_key": (cap["observed_local_free_bytes"] - cap["disk_reserve_bytes"]) / remaining,
             "older_accepted_archive_reference": pinned(source_pack), "volume_deployment_verified": False}
    return {"status": "MIDDLE_YEAR_CAPACITY_SCOPE_VERIFIED_WAITING_FOR_ORIGINAL_NUMERIC_AND_MANAGED_SLOT",
            "primary": first | {"scope": earliest["scope"], "queue_position_1based": earliest["queue_position_1based"],
                "queue": earliest["queue"], "inventory": earliest["entry"]["inventory_scope"], "year_roster": earliest["year_pin"],
                "bucket_prespecified": earliest["inventory"]["prespecified"], "original_physical_owner": earliest["entry"]["write_path"],
                "legacy_ready_phase": "PRESPECIFIED_METADATA_ONLY_NO_ACTUAL_EXPECTED_A_OR_B"},
            "second_generic_scope_in_lane": retained | {"queue_position_1based": alt["queue_position_1based"],
                "physical_owner": alt["entry"]["write_path"], "authorizes_production": False},
            "later_capacity_candidates_do_not_reorder": outside, "2018_retained_numeric_scope": later_expected,
            "missing_coverage_years": [str(y) for y in range(2014,2024) if str(y) not in computed_years],
            "sample_output_metadata": inventory, "old_bucket44_failure": pinned(blocked44), "latest_progress": report_pin,
            "original_local_input_authority": pinned(AUTHORITY), "original_generic_entry": pinned(GENERIC / "run.py"),
            "resource_contract": cap, "media_boundary": media, "opened_qualification_catalogs": sorted(opened_catalogs),
            "market_body_opens": 0, "production_lock_opened": False, "production_started": False, "formal_credit": 0}


if __name__ == "__main__":
    try:
        print(json.dumps(main(), ensure_ascii=False, indent=2))
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
        print(json.dumps({"status": "PREFLIGHT_REFUSED", "reason": str(exc), "formal_credit": 0}, ensure_ascii=False))
        raise SystemExit(1)

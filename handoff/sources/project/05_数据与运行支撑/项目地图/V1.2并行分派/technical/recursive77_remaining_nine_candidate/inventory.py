"""Read the original approved MARKET-independent C100 controls for nine remaining scopes."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
TECH = HERE.parent
LANES = TECH.parent
PROJECT = LANES.parents[2]
FRESH = TECH / "recursive77_fresh_eleven_candidate"
EXISTING = TECH / "recursive77_existing_endpoint_audit"
CENSUS = FRESH / "audit.py"
ELEVEN = FRESH / "ELEVEN_BUCKETS.json"
ELEVEN_SHA = "056c4bc0ce2e49187eca343510ae96864c68ccea2c0dd7f1effa02c0e715fe0a"
CENSUS_SHA = "0c660e5b513d3056344ae73ecf237c1c50370e7386ba03acdba8178c0586e83a"
LOCK = LANES / "v12-heavy.lock"
FACTOR = PROJECT / "因子研究与量化选股"
PROGRESS = FACTOR / "中控/新中控接手_2026-12-01/阶段进度百分比_当前.json"
BATCHES = {"batch-01": (4, 15), "batch-02": (44, 21), "batch-03": (13, 56), "batch-04": (34, 33), "batch-05": (37,)}
NINE = tuple(k for pair in BATCHES.values() for k in pair)


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def raw_pin(path, digest=None):
    need(path.resolve() == path, "PRICE77_NINE_CANONICAL_CONTROL_REQUIRED:" + str(path))
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
    need(digest is None or ref["sha256"] == digest, "PRICE77_NINE_PIN_DRIFT:" + str(path))
    return ref, raw


def read(path, ref=None):
    got, raw = raw_pin(path)
    need(ref is None or got == ref, "PRICE77_NINE_RECEIPT_DRIFT:" + str(path))
    return got, json.loads(raw)


def census():
    code, _ = raw_pin(CENSUS, CENSUS_SHA)
    ref, frozen = raw_pin(ELEVEN, ELEVEN_SHA)
    result = subprocess.run([sys.executable, "-B", str(CENSUS)], cwd=PROJECT, capture_output=True, check=False, timeout=60)
    need(result.returncode == 0 and hashlib.sha256(result.stdout).hexdigest() == ELEVEN_SHA,
         "PRICE77_NINE_EXACT_CANONICAL_C100_REPLAY_REQUIRED:" + result.stderr.decode(errors="replace"))
    old = json.loads(frozen)
    lane0, lane1 = [x["remaining_in_original_order"] for x in old["lanes"]]
    need(lane0 == [28, 4, 44, 13, 34] and lane1 == [31, 15, 21, 56, 33, 37], "PRICE77_NINE_ORIGINAL_LANE_ORDER_DRIFT")
    result = {x["bucket"]: x for x in old["buckets"]}
    return code, ref, old, result


def warn_existing(destination, buckets):
    for number in buckets:
        p = destination / f"bucket_{number:02}"
        need(not p.exists() and not p.is_symlink(), "PRICE77_NINE_PRESERVE_EXISTING_ATTEMPT:" + str(p))


def inventory():
    code, original, old, members = census()
    nine = [members[k] for k in NINE]
    need(all(row["route"] == "CANDIDATE_FIRST_PASS_OF_PREPARED_CACHE_ONLY" and not row["old_window_resume_allowed"]
             and row["c99"]["read_started"] == row["c99"]["read_returned"] == 0
             and row["c100"]["cache_starts"] == row["c100"]["cache_returns"] == 0
             and not row["c100"]["physical_output_present"] and not row["c100"]["retained_window_present"]
             and row["d74"]["source_body_reopened"] is False for row in nine), "PRICE77_NINE_FIRST_PREPARED_READ_EVIDENCE_DRIFT")
    caps = old["first_candidate"]["caps_from_original"]
    parts = [x["frozen_body_reference"]["path"] for row in nine for x in row["d74"]["prepared_parts"]]
    need(len(parts) == len(set(parts)) == 99, "PRICE77_NINE_PREPARED_PARTS_NOT_DISJOINT")
    warn_existing(FRESH / "fresh-001/buckets", NINE)
    outcomes = subprocess.run(["/usr/bin/env", "rg", "--files", str(TECH), "-g", "bucket_commit.json", "-g", "source_window.manifest.json"],
                              text=True, capture_output=True, timeout=30, check=False)
    need(outcomes.returncode in (0, 1), "PRICE77_NINE_RESULT_OWNERSHIP_SCAN_FAILED")
    overlaps = [str(Path(line).relative_to(PROJECT)) for line in outcomes.stdout.splitlines()
                if not Path(line).is_relative_to(HERE) and any(f"bucket_{b:02}" in Path(line).parts for b in NINE)]
    need(not overlaps, "PRICE77_NINE_OTHER_PROJECT_FIXED_OWNER_RECEIPTS:" + ",".join(overlaps))
    axis_ref, progress = read(PROGRESS)
    axis = next(value for key, value in progress.items() if key.startswith("PRICE77") and isinstance(value, dict)
                and "accepted_buckets" in value and "planned_keys" in value)
    lock = LOCK.lstat()
    openers = subprocess.run(["lsof", "-nP", "-Fp", str(LOCK)], capture_output=True, check=False, text=True, timeout=5)
    need(openers.returncode in (0, 1) and not openers.stderr, "PRICE77_NINE_PRODUCTION_OWNER_METADATA_UNKNOWN")
    ids = sorted(int(line[1:]) for line in openers.stdout.splitlines() if line.startswith("p"))
    need((openers.returncode == 0) == bool(ids), "PRICE77_NINE_PRODUCTION_OWNER_METADATA_CONFLICT")
    finals = {}
    for label, path in {
        "old_05_06_release": EXISTING / "original_resume_dispatch/SAME_INODE_RELEASE.json",
        "fresh_28_31_parent_wait": FRESH / "fresh-001/controller_launch/WAIT.json",
        "fresh_28_31_release": FRESH / "fresh-001/controller_launch/SAME_INODE_RELEASE.json",
        "formal_fixed_endpoint_55": EXISTING / "formal_after_fresh/FINAL_READBACK.json",
        "technical_198060_readback": TECH / "history_throughput_reuse/198060_cold_resume_candidate/moderator_follow/READBACK.json",
        "cross26_tail_actual": LANES / "cross26/remaining_2016_00_four_segments_candidate/managed_tail_candidate/moderator_follow/FINAL_READBACK.json",
    }.items():
        finals[label] = raw_pin(path)[0] if path.is_file() else None
    book = {k: axis[k] for k in ("accepted_keys", "planned_keys", "accepted_buckets")}
    sizes = {"buckets": len(nine), "keys": sum(r["keys"] for r in nine), "natives": sum(r["target_natives"] for r in nine),
             "prepared_objects": len(parts), "prepared_bytes": sum(r["bytes_planned_first_consumer_pass"] for r in nine)}
    need(sizes == {"buckets": 9, "keys": 33170, "natives": 310, "prepared_objects": 99, "prepared_bytes": 460743441},
         "PRICE77_NINE_SCOPE_SIZES_DRIFT")
    return {"status": "PRICE77_REMAINING_NINE_REPRODUCED_FROM_ORIGINAL_C100",
            "at": datetime.now(timezone.utc).isoformat(), "fixed_endpoint": old["endpoint"], "full_history": False,
            "scope": sizes, "batches": {k: list(v) for k, v in BATCHES.items()}, "source_code": code, "original_eleven": original,
            "current_output_search_matches": overlaps, "nine": nine, "original_caps": caps, "prior_control_receipts_observed": finals,
            "production_lease_metadata": {"path": str(LOCK), "device": lock.st_dev, "inode": lock.st_ino,
                                           "open_pid_metadata": ids, "disk_free_bytes": shutil.disk_usage(HERE).free},
            "project_progress": axis_ref, "current_fixed_endpoint_axis": book,
            "projected_after_exact_formal_55_then_9": {"accepted_buckets": 64, "accepted_keys": 277130,
                                                       "independent_numeric_or_nonfinite_new_cases": 620},
            "production_lock_opened": False, "prepared_member_bodies_reopened": 0,
            "production_started": False, "authorization_issued": False, "formal_credit": 0}


if __name__ == "__main__":
    need(sys.argv[1:] == ["read-only"], "PRICE77_NINE_NO_PRODUCTION_MODE")
    print(json.dumps(inventory(), ensure_ascii=False, indent=2))

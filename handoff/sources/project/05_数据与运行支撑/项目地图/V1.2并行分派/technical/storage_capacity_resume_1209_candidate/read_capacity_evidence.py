"""Read existing archive receipts and file hashes without opening factor or market tables."""

from collections import defaultdict
from hashlib import file_digest
import json
from pathlib import Path
import stat


ROOT = Path(__file__).resolve().parents[5]
HERE = Path(__file__).resolve().parent
ARCHIVES = HERE.parent / "history_storage_pack_candidate"
FROZEN = (
    ROOT / "因子研究与量化选股/Goal接手推进_2026-12-03"
    / "technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json"
)
STATS = ROOT / "因子研究与量化选股/技术265进度统计/技术265进度_当前.json"
GIB = 2**30


def require(condition, label):
    if not condition:
        raise ValueError(label)


def read(path):
    return json.loads(path.read_bytes())


def inspect(path):
    require(path.is_relative_to(ROOT) and path.resolve(strict=True) == path, str(path))
    before = path.stat()
    require(stat.S_ISREG(before.st_mode), str(path))
    with path.open("rb") as handle:
        digest = file_digest(handle, "sha256").hexdigest()
    after = path.stat()
    before_pin = (before.st_dev, before.st_ino, before.st_mtime_ns, before.st_size)
    after_pin = (after.st_dev, after.st_ino, after.st_mtime_ns, after.st_size)
    require(before_pin == after_pin, f"Changed during read: {path}")
    return {
        "path": str(path.relative_to(ROOT)),
        "bytes": after.st_size,
        "sha256": digest,
        "allocated_bytes": after.st_blocks * 512,
    }


def verify(ref):
    path = Path(ref["path"])
    observed = inspect(path)
    require(
        observed["bytes"] == ref["bytes"] and observed["sha256"] == ref["sha256"],
        f"Recorded digest or length differs: {path}",
    )
    return observed


def annual_scope(inventory, report):
    frozen = read(inventory)
    expected = defaultdict(lambda: {"target_security_years": 0, "target_keys": 0})
    for row in frozen["rows"]:
        year = expected[row["year"]]
        year["target_security_years"] += row["native_years"]
        year["target_keys"] += row["keys"]
    require(sum(row["target_keys"] for row in expected.values()) == frozen["keys"], "Frozen key total")
    stats = read(STATS)
    den = stats["denominator"]
    require(den["keys"] == frozen["keys"], "Progress key total")
    require(sum(row["target_security_years"] for row in expected.values()) == den["security_years"],
            "Frozen security-year total")
    require(inspect(STATS)["sha256"] == report["statistics_sha256"], "Progress snapshot drift")
    for year, row in expected.items():
        observed = report["scope_by_year"].get(year, {})
        row["measured_security_years"] = observed.get("security_years", 0)
        row["measured_keys"] = observed.get("keys", 0)
        row["remaining_keys"] = row["target_keys"] - row["measured_keys"]
        allocated = observed.get("allocated_bytes", 0)
        row["tables_and_windows_allocated_bytes"] = allocated
        row["tables_and_windows_allocated_bytes_per_key"] = (
            allocated / row["measured_keys"] if row["measured_keys"] else None
        )
    require(sum(row["remaining_keys"] for row in expected.values()) == report["remaining_keys"],
            "Remaining key total")
    return dict(sorted(expected.items()))


def main():
    report = read(HERE / "ORIGINAL_STORAGE_METADATA_READBACK.json")
    annual = annual_scope(FROZEN, report)
    middle_keys = sum(row["remaining_keys"] for year, row in annual.items() if "2014" <= year <= "2023")
    expanded = ARCHIVES / "frame_repack_expanded_candidate"
    bundles_path = expanded / "BOUNDED_BUNDLES_SUMMARY.json"
    bundles = read(bundles_path)
    cold_path = expanded / "cross_root_restore_candidate/FINAL_READBACK.json"
    cold = read(cold_path)
    cold_runs = {row["bundle"]: row for row in cold["bundles"]}
    verified_frames = []
    for row in bundles["bounded_bundles"]:
        frame = row["archives"]["frame"]
        archive = verify(frame["archive_ref"])
        wait = verify(row["actual_wait"])
        source_wait = read(ROOT / wait["path"])
        require(source_wait["exit_code"] == 0, f"Pack wait for {row['label']}")
        entry = {"bundle": row["label"], "keys": row["keys"], "frame_archive": archive,
                 "pack_wait": wait, "source_restored_sha256_members": frame["members_restored_sha256"],
                 "frame_bytes_per_key_at_pack": frame["readback_bytes_per_key"],
                 "frame_bytes_per_key_on_reread": archive["allocated_bytes"] / row["keys"]}
        if row["label"] in cold_runs:
            closed = cold_runs[row["label"]]
            require(closed["archive"] == frame["archive_ref"] and closed["keys"] == row["keys"],
                    f"Restore archive binding for {row['label']}")
            restore_wait = verify(closed["wait"])
            require(read(ROOT / restore_wait["path"])["actual_exit"] == 0, f"Restore wait for {row['label']}")
            entry["original_C140_private_restore"] = {
                "wait": restore_wait, "complete": verify(closed["complete"]), "keys": closed["keys"],
                "files_rehashed": closed["files_rehashed"],
            }
        verified_frames.append(entry)

    pair_path = (ARCHIVES / "production_receipt_pack_candidate/recovered-pair-f44o8myr"
                 / "PAIR_STORAGE_AND_ORIGINAL_RESTORE_READBACK.json")
    pair = read(pair_path)
    recovered = []
    for row in pair["rows"]:
        frame = row["archive_allocation"]["frame"]
        wait = verify(row["native_waits"]["cold"])
        require(read(ROOT / wait["path"])["native_exit"] == 0, f"Restore wait for {row['scope']}")
        recovered.append({
            "scope": row["scope"], "keys": row["keys"], "frame_archive": verify(frame["arc"]),
            "cold_wait": wait, "cold_receipt": verify(row["cold_readback"]),
            "allocation_replicates": frame["allocation_repeats"],
        })

    usable = report["available_on_project_volume_bytes"] - report["original_execution_free_byte_floor"]
    remaining = report["remaining_keys"]
    native_scenario = report["same_sample_mix_remaining_allocation_scenario_bytes"]
    mix = bundles["bounded_bundles_weighted"]["frame_allocated_bytes_per_key"]
    print(json.dumps({
        "status": "PRIVATE_EVIDENCE_PINS_VERIFIED_FULL_HISTORY_CAPACITY_PENDING",
        "frozen_scope": inspect(FROZEN),
        "annual_scope": annual,
        "middle_2014_2023_remaining_keys": middle_keys,
        "middle_2014_2023_share_of_remaining": middle_keys / remaining,
        "usable_after_original_8_gib_reserve_gib": usable / GIB,
        "native_same_mix_scenario_gib": native_scenario / GIB,
        "native_same_mix_scenario_deficit_gib": (native_scenario - usable) / GIB,
        "raw_budget_bytes_per_key_at_extra_gib": {
            str(extra): max(0, usable - extra * GIB) / remaining for extra in (0, 10, 20, 30)
        },
        "bounded_bundle_mix_illustrative_headroom_gib_before_extra_use": (usable - mix * remaining) / GIB,
        "bounded_bundles_receipt": inspect(bundles_path),
        "private_C140_restore_receipt": inspect(cold_path),
        "private_C140_restore_boundary_receipt": verify(cold["boundary_receipt"]),
        "reread_bounded_frame_archives": verified_frames,
        "recovered_production_receipts": inspect(pair_path),
        "reread_production_sample_frame_archives": recovered,
        "formal_coverage_credit_this_task": 0,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

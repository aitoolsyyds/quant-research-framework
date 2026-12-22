"""Locate storage samples within the existing TECH265 queue using frozen job metadata."""

from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path


PROJECT = Path(__file__).resolve().parents[5]
NATIVE = PROJECT / "因子研究与量化选股/Goal接手推进_2026-12-03"
SCOPE = NATIVE / "technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json"
QUEUE = NATIVE / "technical_generic_execution_queue_v1"
MIDDLE_YEARS = {str(year) for year in range(2014, 2024)}
COMPONENTS = 316


def read(path, expected=None):
    payload = path.read_bytes()
    reference = {"path": str(path), "bytes": len(payload), "sha256": sha256(payload).hexdigest()}
    if expected is not None:
        assert reference == expected
    return json.loads(payload), reference


def sample():
    partition_scope, partition_reference = read(SCOPE)
    partitions = {(row["year"], row["bucket"]): row for row in partition_scope["rows"]}
    assert len(partitions) == 1_024
    assert partition_scope["keys"] == sum(row["keys"] for row in partitions.values()) == 3_243_359_220

    grouped = defaultdict(list)
    schedules = {}
    queue_references = []
    for lane in range(2):
        queue, reference = read(QUEUE / f"lane_{lane}/QUEUE.json")
        queue_references.append(reference)
        for ordinal, row in enumerate(queue["scopes"], start=1):
            key = row["year"], row["bucket"]
            assert key not in schedules and row["keys"] == partitions[key]["keys"]
            schedules[key] = (lane, ordinal)

    year_references = []
    for year in sorted(MIDDLE_YEARS):
        ref = partitions[(year, 0)]["year_scope"]
        roster, reference = read(Path(ref["path"]), ref)
        year_references.append(reference)
        assert roster["year"] == year
        by_partition = defaultdict(int)
        for job in roster["jobs"]:
            native, days, keys = job["native"], job["observations"], job["component_keys"]
            assert days > 0 and keys == days * COMPONENTS
            partition = year, native % 64
            by_partition[partition] += keys
            lane_ordinal = schedules.get(partition)
            band = min((days - 1) // 63, 3)
            grouped[(year, band)].append((lane_ordinal, native, days, keys))
        assert all(by_partition[(year, bucket)] == partitions[(year, bucket)]["keys"] for bucket in range(64))

    strata = []
    for (year, band), jobs in sorted(grouped.items()):
        lane_samples = []
        for lane in range(2):
            jobs_in_lane = [job for job in jobs if job[0] is not None and job[0][0] == lane]
            if jobs_in_lane:
                (lane_number, ordinal), native, days, keys = min(jobs_in_lane)
                lane_samples.append({"lane": lane_number, "queue_ordinal": ordinal, "native": native,
                                     "bucket": native % 64, "observation_days": days, "keys": keys})
        strata.append({"year": year, "observation_days_min": 63 * band + 1,
                       "observation_days_max": 63 * (band + 1) if band < 3 else None,
                       "frozen_scope_security_years": len(jobs), "frozen_scope_keys": sum(job[3] for job in jobs),
                       "first_scheduled_candidate_per_lane": lane_samples})

    return {"status": "FROZEN_MIDDLE_YEAR_STORAGE_SAMPLE_LOCATIONS_VERIFIED_METADATA_ONLY",
            "partition_reference": partition_reference, "queue_references": queue_references,
            "year_references": year_references, "strata": strata,
            "scope_keys": sum(row["frozen_scope_keys"] for row in strata),
            "schedule_or_approval_changed": False, "formal_coverage_credit": 0}


if __name__ == "__main__":
    print(json.dumps(sample(), ensure_ascii=False, indent=2))

"""Check committed fiscal outputs independently without granting official credit."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sys
from time import time_ns

from pyarrow import parquet

WORK = Path(__file__).resolve().parent
OUTPUT = WORK / "production_candidate/run-001/output"
FIELDS = ("security_id", "source_id", "period_id", "component_id", "source_version", "project_version")
TABLES = {"facts", "envelopes", "leaves", "refs", "versions", "leaf_paths", "version_paths"}


def pinned(path):
    content = path.read_bytes()
    return {"path": str(path), "bytes": len(content), "sha256": sha256(content).hexdigest()}


def read_period(period, *, preflight=WORK / "MODERATOR_ORIGINAL_PREFLIGHT.json", output=OUTPUT):
    scope = json.loads(preflight.read_bytes())
    bindings = scope.get("bindings", scope)
    expected = bindings["calendar"][period]
    frozen_samples = bindings["expected"][period]["frozen_sample_count"]
    observed = sorted((output / f"period={period}").glob("bucket=*/commit.json"))
    keys, buckets, references = set(), set(), []
    states = Counter()
    producer_samples = 0
    for commit in observed:
        record = json.loads(commit.read_bytes())
        bucket = int(commit.parent.name.removeprefix("bucket="))
        assert bucket not in buckets and 0 <= bucket < 64
        assert (record["bucket"], record["period"], record["decision_at"]) == (
            bucket, period, expected["decision_at"])
        assert record["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED" and record["origin"] == "REAL"
        assert set(record["files"]) == TABLES and 0 <= record["samples"] <= record["keys"]
        producer_samples += record["samples"]
        for name, ref in record["files"].items():
            table = commit.with_name(f"{name}.parquet")
            assert table.resolve() == table and pinned(table) == ref
            assert parquet.ParquetFile(table).metadata.num_rows >= 0
        content = parquet.read_table(commit.with_name("facts.parquet"), columns=[*FIELDS, "state"])
        columns = content.to_pydict()
        assert all(value == period for value in columns["period_id"])
        bucket_keys = set(zip(*(columns[column] for column in FIELDS), strict=True))
        assert content.num_rows == record["keys"] == len(bucket_keys)
        assert keys.isdisjoint(bucket_keys)
        bucket_states = Counter(columns["state"])
        assert bucket_states == record["states"]
        keys.update(bucket_keys)
        buckets.add(bucket)
        states.update(bucket_states)
        references.append(pinned(commit))
    assert len(keys) <= expected["keys"] and producer_samples <= frozen_samples
    if len(buckets) == 64:
        assert len(keys) == expected["keys"] and producer_samples == frozen_samples
    return {"status": "COMMITTED_STRUCTURE_COMPLETE" if len(buckets) == 64 else "COMMITTED_STRUCTURE_PREFIX",
            "period": period, "at": datetime.now(timezone.utc).astimezone().isoformat(),
            "verified_buckets": len(buckets), "planned_buckets": 64, "keys": len(keys),
            "expected_keys": expected["keys"], "physical_tables": len(buckets) * len(TABLES),
            "states": dict(states), "producer_marked_samples": producer_samples,
            "independent_numeric_samples": 0, "formal_increment": 0,
            "frozen_scope": pinned(preflight), "commit_refs": references}


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    result = read_period(sys.argv[1])
    receipt = WORK / f"MODERATOR_{result['period']}_COMMITTED_{time_ns()}.json"
    with receipt.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    assert json.loads(receipt.read_bytes()) == result
    print(json.dumps({k: v for k, v in result.items() if k != "commit_refs"}, ensure_ascii=False))
    print(receipt)

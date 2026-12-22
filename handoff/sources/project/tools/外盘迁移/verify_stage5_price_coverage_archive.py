"""Verify the archived daily coverage results without changing canonical market data."""
from hashlib import file_digest
import json
from pathlib import Path
import sys

from pyarrow import compute, parquet


def read(path):
    return json.loads(path.read_bytes())


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    ref = read(source.parent / "manifest.json")["files"][str(source)]
    with source.open("rb") as stream:
        assert source.stat().st_size == ref["bytes"] and file_digest(stream, "sha256").hexdigest() == ref["sha256"]
    base = next(folder for folder in source.parents if folder.name == "B_行情资格规模")
    coverage = read(base / "coverage_qc.json")
    warmup = parquet.read_table(base / "warmup_coverage.parquet", columns=["available_daily_sessions_before_clock"])
    assert warmup.num_rows == coverage["canonical_keys"]
    for days, expected in coverage["daily_history_thresholds"].items():
        observed = compute.sum(compute.greater_equal(warmup[0], int(days))).as_py()
        assert observed == expected["sufficient"] and warmup.num_rows - observed == expected["insufficient"]
    adjustment = base / "missing_prices_increment_v1"
    added = parquet.read_table(adjustment / "affected38_keys_before_after.parquet",
                               columns=["permaticker", "after_available_ordinary_rows"])
    assert set(added["permaticker"].to_pylist()) == set(coverage["unmapped_ids"])
    delta = read(adjustment / "coverage_delta.json")["generic_thresholds_not_indicators"]
    for days, expected in delta.items():
        count = compute.sum(compute.greater_equal(added["after_available_ordinary_rows"], int(days))).as_py()
        assert count == expected["newly_sufficient"]
        assert expected["after_sufficient"] == expected["before_sufficient"] + count
    return {"warmup_keys": warmup.num_rows, "affected_keys": added.num_rows}


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:])), ensure_ascii=False))

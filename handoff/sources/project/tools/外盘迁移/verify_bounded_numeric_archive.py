"""Verify the saved numeric comparison and legacy artifact bindings without running factors."""

from collections import Counter
from hashlib import file_digest
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


def verify(source, destination):
    archive = source.parent
    if source.resolve(strict=True) != destination.resolve(strict=True):
        raise ValueError("The original result path differs from the checked copy")
    def read(name):
        return json.loads((archive / name).read_text())
    handoff = read("handoff.json")
    for record in handoff["files"]:
        path = Path(record["path"])
        with path.open("rb") as stream:
            assert record["bytes"] == path.stat().st_size and record["sha256"] == file_digest(stream, "sha256").hexdigest(), path
    report = read("artifact_readback.json")
    assert report["status"] == "PASS" and all(report["checks"].values())
    rows = read("numeric_results.json")
    comparison = read("independent_numeric_comparison.json")
    parquet = pq.read_table(archive / "numeric_results.parquet", use_threads=False)
    parquet.validate(full=True)
    keys = ("source_id", "security_id", "period_id")
    def index(records, fields):
        indexed = {tuple(str(row[key]) for key in keys): tuple(row[key] for key in fields) for row in records}
        assert len(indexed) == len(records)
        return indexed
    fields = ("quality_status", "raw_value", "exclusion_reason", "latest_input_available_at")
    actual = index(rows, fields)
    assert index(parquet.select([*keys, *fields]).to_pylist(), fields) == actual
    reviewed = index(comparison, ("actual_status", "actual_raw", "pass"))
    assert len(actual) == len(reviewed) == 1270 and actual.keys() == reviewed.keys()
    assert all((reason or status, value, True) == reviewed[key]
               for key, (status, value, reason, _) in actual.items())
    states = Counter(row["quality_status"] for row in rows)
    assert states["valid"] == handoff["valid"] == 690 and sum(states.values()) - states["valid"] == handoff["excluded"] == 580
    raw = pq.read_metadata(archive / "real_input_21.parquet")
    assert raw.num_rows == handoff["source_rows"] == 94086
    return {"sample_results": len(rows), "valid": states["valid"], "excluded": 580,
            "original_input_sample_rows": raw.num_rows, "original_readback_checks": report["passed"]}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(s) for s in sys.argv[1:])), ensure_ascii=False))

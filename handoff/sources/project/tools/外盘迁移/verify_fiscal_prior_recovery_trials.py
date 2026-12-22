"""Verify frozen fiscal recovery tests through their original artifact paths."""
from collections import Counter
import gzip
from hashlib import file_digest
import json
from pathlib import Path
import sys
from pyarrow import parquet


def read(path):
    return json.loads(path.read_bytes())


def checked(reference):
    path = Path(reference["path"])
    with path.open("rb") as stream:
        assert path.stat().st_size == reference["bytes"] and file_digest(stream, "sha256").hexdigest() == reference["sha256"]
    return path


def gzip_cases(source):
    result = read(source / "result.json")
    assert result["status"] == "D97_ARTIFICIAL_BINDING_PASSED" and result["real_prepared_opens"] == 0
    assert int((source.parent / "artificial.exit").read_text()) == 0
    total = 0
    for scenario, test in result["scenarios"].items():
        counts = Counter()
        for path in (source / (scenario + "_buckets")).glob("*.commit.json"):
            commit = read(path)
            with gzip.open(checked(commit["payload"]), "rt") as stream:
                actual = Counter(json.loads(line)["state"] for line in stream)
            assert actual == commit["states"] and sum(actual.values()) == commit["keys"]
            counts.update(actual)
        assert counts == test["states"] and sum(counts.values()) == test["payload_keys"]
        total += sum(counts.values())
    assert total == result["checked_keys"]
    return {"cases": len(result["scenarios"]), "rows": total}


def parquet_cases(source):
    result = read(source / "test_summary.json")
    assert result["status"] == "D111_ARTIFICIAL_PASS" and result["real_prepared_reads"] == 0
    assert int((source.parent / "public_native.exit").read_text()) == 0
    manifests = set()
    observed = set()
    for period in ("201002", "201003"):
        resume, linked = (read(source / stage / f"commit_{period}.json") for stage in ("recovered", "linked"))
        assert resume["keys"] == linked["keys"]
        assert [b["typed_rows_sha256"] for b in resume["buckets"]] == [b["typed_rows_sha256"] for b in linked["buckets"]]
        for summary in (resume, linked):
            subtotal = Counter()
            for bucket in summary["buckets"]:
                path = checked(bucket["commit"])
                record = read(path)
                assert path.is_relative_to(source) and record["period"] == period and record["keys"] == bucket["keys"]
                for ref in record["files"].values():
                    checked(ref)
                table = parquet.read_table(record["files"]["facts"]["path"], columns=["security_id", "source_id", "state"])
                states = Counter(table["state"].to_pylist())
                assert states == record["states"] and table.num_rows == record["keys"]
                assert record["typed_rows_sha256"] == bucket["typed_rows_sha256"]
                subtotal.update(states)
                manifests.add(path)
                observed.update((period, row["security_id"], row["source_id"]) for row in table.to_pylist())
            assert subtotal == summary["states"] and sum(subtotal.values()) == summary["keys"]
    assert len(observed) == result["artificial_total_keys"]
    return {"cases": len(result["checks"]), "rows": len(observed), "bucket_receipts": len(manifests), "months": 2}


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    data = read(source.parent / "delivery_manifest.json")
    files = data.get("own_members") or data["members"]
    expected = [ref for name, ref in files.items() if name.startswith("artificial_v1/")]
    paths = {checked(ref) for ref in expected}
    assert {path for path in source.rglob("*") if path.is_file()} == paths
    details = parquet_cases(source) if (source / "test_summary.json").exists() else gzip_cases(source)
    return {"files": len(expected), "bytes": sum(ref["bytes"] for ref in expected), **details}


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:])), ensure_ascii=False))

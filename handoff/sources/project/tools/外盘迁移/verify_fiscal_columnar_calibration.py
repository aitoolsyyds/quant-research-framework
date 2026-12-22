"""Verify the original D107 archive bindings and replay its saved query scope with Arrow."""

from collections import Counter
from hashlib import file_digest
import json
from pathlib import Path
import sys

import pyarrow.compute as pc
import pyarrow.parquet as pq


def bound(ref):
    path = Path(ref["path"])
    with path.open("rb") as stream:
        assert path.stat().st_size == ref["bytes"] and file_digest(stream, "sha256").hexdigest() == ref["sha256"], path
    return path


def read(path):
    return json.loads(path.read_bytes())


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    archive = source.parent
    candidate = archive / "candidate_v1"
    ready = read(archive / "RESULT_READY.json")
    index = read(bound(ready["index"]))
    delivery = read(bound(ready["delivery"]))
    query = read(archive / "sql_query_receipt.json")
    old_verification = read(bound(ready["verify"]))
    refs = [*index["files"], *index["bucket_commits"],
            *(ref for name, ref in delivery["members"].items() if name.startswith("candidate_v1/"))]
    paths = [bound(ref) for ref in refs]
    assert len(set(paths)) == len(paths) == 516
    data_paths = candidate.resolve(strict=True)
    assert {path.resolve(strict=True) for path in paths} == {
        path.resolve(strict=True) for path in data_paths.rglob("*") if path.is_file()
    }
    market = Counter()
    picked = []
    target = query["projected_lookup_key"]
    fields = query["projection_fields"].split(", ")
    for ref in index["bucket_commits"]:
        commit_path = Path(ref["path"])
        commit = read(commit_path)
        facts = commit_path.parent / "facts.parquet"
        assert pq.read_metadata(facts).num_rows == commit["keys"]
        table = pq.read_table(facts, columns=["state", "actual_published_at", "actual_available_at"], use_threads=False)
        table.validate(full=True)
        for item in pc.value_counts(table["state"]).to_pylist():
            market[item["values"]] += item["counts"]
        assert all(table[column].null_count == table.num_rows for column in ("actual_published_at", "actual_available_at"))
        if commit["bucket"] == int(target[0].split(":")[1]) % 64:
            selected = pq.read_table(facts, columns=fields, filters=[("security_id", "=", target[0]),
                                                                          ("period_id", "=", target[1])], use_threads=False)
            picked.extend(selected.to_pylist())
    assert market == query["full_states"] == old_verification["states"]
    assert len(picked) == len({row["source_id"] for row in picked}) == query["projected_rows"]
    assert Counter(row["state"] for row in picked) == query["projected_states"]
    assert all(isinstance(row[k], str) for row in picked if row["state"] == "FINITE" for k in ("raw_numerator", "raw_denominator"))
    assert old_verification["mismatches"] == 0 and old_verification["checked_all_fields"] is True
    assert ready["canonical_typed_rows_sha256"] == old_verification["decoded_typed_sha256"] == old_verification["reference_typed_sha256"]
    return {"files_bound": len(paths), "parquet_tables": len(index["files"]), "buckets": len(index["bucket_commits"]),
            "keys": sum(market.values()), "states": dict(market), "projected_keys": len(picked)}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(s) for s in sys.argv[1:])), ensure_ascii=False))

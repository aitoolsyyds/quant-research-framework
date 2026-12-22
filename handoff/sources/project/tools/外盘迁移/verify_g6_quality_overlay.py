"""Verify a completed G6 quality overlay through its original read-only interface."""
from hashlib import file_digest
import json
from pathlib import Path
import sys

from pyarrow import parquet


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    release = source.parents[1]
    manifest = json.loads((release / "delivery_manifest.json").read_text())
    expected = {item["path"]: item for item in manifest["files"]
                if Path(item["path"]).is_relative_to(source)}
    files = sorted(path for path in source.rglob("*") if path.is_file())
    assert set(map(str, files)) == set(expected)
    for path in files:
        with path.open("rb") as stream:
            item = expected[str(path)]
            assert path.stat().st_size == item["bytes"] and file_digest(stream, "sha256").hexdigest() == item["sha256"]

    sys.path.insert(0, str(release))
    from reader import CorrectedReader

    reader = CorrectedReader(release / "release.json")
    qa = json.loads((release / "validation.json").read_text())
    assert all(item["pass"] for item in qa["checks"])
    summaries = {}
    for table in reader.release["tables"]:
        kwargs = {"max_total_rows": 122880, "max_total_bytes": 30_000_000}
        counts = {kind: sum(batch.num_rows for batch in reader.iter_sidecar(table, kind, columns, **kwargs))
                  for kind, columns in (("quality", ["parquet_physical_ordinal"]),
                                        ("row_masks", ["parquet_physical_ordinal"]),
                                        ("errors", ["code"]))}
        assert counts["quality"] == counts["row_masks"] == qa["by_table"][table]["rows"]
        assert counts["errors"] == 0 and reader.qc(table)
        summaries[table] = counts
    changed = parquet.ParquetFile(source / "changed_cells.parquet").metadata.num_rows
    assert changed == qa["totals"]["cells_corrected"]
    return {"files": len(files), "bytes": sum(file.stat().st_size for file in files),
            "changed_cells": changed, "sidecars": summaries, "original_validation_checks": qa["tests"],
            "parent_facts_read_only": True}


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:])), ensure_ascii=False))

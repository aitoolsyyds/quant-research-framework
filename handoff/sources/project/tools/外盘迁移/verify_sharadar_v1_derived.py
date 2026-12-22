"""Check frozen generated Sharadar files through their historical entries."""
import csv
from hashlib import file_digest
import json
from pathlib import Path
import sys
from pyarrow.parquet import ParquetFile


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    review = source.parent.parent
    manifest = review / "review_batch_v1_manifest.json"
    assert read(review / "review_batch_v1_receipt.json")["manifest_sha256"] == sha(manifest)
    refs = {entry["path"]: entry for entry in read(manifest)["artifacts"]}
    entry = refs[str(source)]
    assert entry["bytes"] == source.stat().st_size and entry["sha256"] == sha(source)
    result = {"frozen_bytes": entry["bytes"]}
    if source.suffix == ".parquet":
        table = ParquetFile(source)
        assert table.metadata.num_rows > 0 and next(table.iter_batches(batch_size=32)).num_rows > 0
        result["rows"] = table.metadata.num_rows
    elif source.suffix == ".csv":
        with source.open(newline="") as stream:
            result["rows"] = sum(1 for _ in csv.DictReader(stream))
    else:
        read(source)
    return result


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:]))))

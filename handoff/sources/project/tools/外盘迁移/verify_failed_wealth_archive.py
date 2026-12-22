"""Read the terminal failure and validate archived table footers and file digests."""

from hashlib import file_digest
import json
from pathlib import Path
import sys
import pyarrow.parquet as pq

def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    failure = source / "FAILED.json"
    tables = ("wealth_candidates.parquet", "wealth_status.parquet")
    assert {path.name for path in source.iterdir()} == {failure.name, *tables}
    note = json.loads(failure.read_text())
    assert note["status"] == "failed_after_candidate_write" and "no candidate_labels saved" in note["reason"]
    records = {}
    for name in (failure.name, *tables):
        path = source / name
        with path.open("rb") as stream:
            record = {"bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}
        if name in tables:
            metadata = pq.read_metadata(path)
            record.update(rows=metadata.num_rows, row_groups=metadata.num_row_groups)
        records[name] = record
    return {"archived_status": note["status"], "files": records, "formal_labels_present": False,
            "data_values_decoded": False}

if __name__ == "__main__":
    print(json.dumps(verify(*(Path(arg) for arg in sys.argv[1:])), ensure_ascii=False))

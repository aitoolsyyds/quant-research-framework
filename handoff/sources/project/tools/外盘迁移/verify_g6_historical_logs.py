"""Check frozen standalone G6 diagnostics without opening the shared parent state."""
from hashlib import file_digest
import json
from pathlib import Path
import sys

source, target = map(Path, sys.argv[1:])
assert source.resolve(strict=True) == target.resolve(strict=True)
manifest = json.loads((source.parent / "delivery_manifest.json").read_text())
item = next(item for item in manifest["files"] if item["path"] == str(source))
with source.open("rb") as stream:
    assert source.stat().st_size == item["bytes"] and file_digest(stream, "sha256").hexdigest() == item["sha256"]
if source.name == "artificial_results.json":
    data = json.loads(source.read_text())
    assert data["tests"] == len(data["checks"]) and all(check["pass"] for check in data["checks"])
    assert data["original_source_reads"] == 0 and not data["frozen_v3_modified"]
if source.suffix == ".log":
    assert source.read_text().strip()
print(json.dumps({"historical_file": source.name, "bytes": item["bytes"]}))

"""Verify Nasdaq price-quality results against both original delivery manifests."""

from hashlib import file_digest
import json
from pathlib import Path
import sys


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    root = next(path for path in source.parents if path.name == "纳斯达克免费数据获取_2026-11-30")
    final = read(root / "FINAL_SNAPSHOT.json")
    snapshot = Path(final["path"])
    index_path = snapshot / "snapshot_index.json"
    manifest_path = root / "manifest.json"
    assert digest(index_path) == final["snapshot_index_sha256"]
    assert digest(manifest_path) == final["source_manifest_sha256"]
    assert digest(root / "final_delivery_receipt.json") == final["delivery_receipt_sha256"]
    live = {Path(ref["path"]): ref for ref in read(manifest_path)["derived_artifacts"]}
    fixed = {snapshot / ref["path"]: ref for ref in read(index_path)["files"]}
    ref = (live | fixed)[source]
    assert (source.stat().st_size, digest(source)) == (ref["bytes"], ref["sha256"])

    checks = ("date_field_quality.csv.gz", "date_quality_integrity.json",
              "field_year_quality.csv", "field_year_quality.summary.json")
    for name in checks:
        assert live[root / "derived" / name]["sha256"] == fixed[snapshot / "derived" / name]["sha256"]
    directory = source.parent
    summary = read(directory / "field_year_quality.summary.json")
    integrity = read(directory / "date_quality_integrity.json")
    assert summary["date_rows"] == integrity["date_rows"]
    assert integrity["date_quality_sha256"] == live[root / "derived" / checks[0]]["sha256"]
    assert integrity["year_quality_sha256"] == live[root / "derived" / checks[2]]["sha256"]
    return {"archived_date_rows": integrity["date_rows"], "archived_year_rows": summary["field_year_rows"],
            "original_manifest_match": True}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))

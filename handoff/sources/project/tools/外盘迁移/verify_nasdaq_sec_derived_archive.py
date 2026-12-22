"""Verify the generated SEC tables using the frozen Nasdaq delivery records."""

from hashlib import file_digest
import json
from pathlib import Path
import sys


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = next(path for path in source.parents if path.name == "纳斯达克免费数据获取_2026-11-30")
    fixed = read(root / "FINAL_SNAPSHOT.json")
    snapshot = Path(fixed["path"])
    index = snapshot / "snapshot_index.json"
    manifest = root / "manifest.json"
    assert digest(index) == fixed["snapshot_index_sha256"]
    assert digest(manifest) == fixed["source_manifest_sha256"]
    current = {Path(item["path"]): item for item in read(manifest)["derived_artifacts"]}
    archived = {snapshot / item["path"]: item for item in read(index)["files"]}
    reference = (current | archived)[source]
    assert (source.stat().st_size, digest(source)) == (reference["bytes"], reference["sha256"])
    logical = root / "derived"
    directory = source.parent
    gate = read(directory / "companyfacts_availability_gate.json")
    quality = read(directory / "companyfacts_quality.json")
    fsds = read(directory / "fsds_quality.json")
    fact = current[logical / "companyfacts_selected_vintages.csv.gz"]
    assert fact["sha256"] == gate["source_sha256"]
    assert quality["selected_fact_rows"] == gate["total_rows"]
    assert gate["candidate_rows_with_acceptance_and_nonfuture_period"] + gate["rows_excluded_from_generic_historical_realised_loader"] == gate["total_rows"]
    assert fsds["duplicate_accessions_across_packages"] == 0
    return {"companyfacts_recorded_rows": gate["total_rows"],
            "quarantine_recorded_rows": gate["rows_excluded_from_generic_historical_realised_loader"],
            "fsds_recorded_accessions": fsds["unique_accessions"], "original_manifest_match": True}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))

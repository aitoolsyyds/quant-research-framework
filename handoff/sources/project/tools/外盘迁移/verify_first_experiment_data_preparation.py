"""Verify the existing first-experiment preparation artifacts without re-freezing."""

import csv
import gzip
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import sys

from pyarrow.parquet import ParquetFile


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def csv_count(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", newline="") as stream:
        return sum(1 for _ in csv.DictReader(stream))


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = source.parent
    manifest_path = root / "F4_fixed_manifest.json"
    original_digest = read(root / "F4_fixed_receipt.json")["manifest_sha256"]
    assert digest(manifest_path) == original_digest
    manifest = read(manifest_path)
    refs = {Path(ref["path"]): ref for ref in manifest["artifacts"]
            if ref["relative_path"].startswith(("derived/", "evidence/"))}
    assert len(refs) == 24
    assert set(refs) == {path for name in ("derived", "evidence") for path in (root / name).rglob("*") if path.is_file()}
    for path, ref in refs.items():
        assert (path.stat().st_size, digest(path)) == (ref["bytes"], ref["sha256"]), path
    derived = root / "derived"
    checks = manifest["local_checks"]
    assert csv_count(derived / "Assets_annual_form_vintages.csv.gz") == checks["prepared_Assets_versions"]
    assert csv_count(derived / "Assets_annual_form_quarantine.csv.gz") == 10941
    for name, count in (
        ("AAPL_MSFT_opening_inputs_2019_2020.csv", "opening_rows"),
        ("calendar_2018_2021_input.csv", "calendar_rows"),
        ("AAPL_official_action_history.csv", "AAPL_action_rows"),
        ("MSFT_2019_2020_original_dividend_declarations.csv", "MSFT_original_cash_declarations"),
    ):
        assert csv_count(derived / name) == checks[count]
    with (derived / "fsdn_class_observations.jsonl").open() as stream:
        assert sum(1 for _ in stream) == checks["FSDN_observation_groups"]
    parquet = ParquetFile(derived / "OSAP_first_pair_raw_2010_2025.parquet")
    assert parquet.metadata.num_rows == checks["OSAP_pair_rows"]
    assert parquet.schema_arrow.names == ["permno", "yyyymm", "Mom12m", "AssetGrowth"]
    completed = subprocess.run([sys.executable, "-B", str(root / "verify_and_freeze.py")],
                               capture_output=True, text=True)
    assert completed.returncode == 1 and completed.stderr.strip() == "F4 fixed;verify instead of overwriting"
    assert digest(manifest_path) == original_digest
    return {"verified_manifest_files": len(refs), "asset_rows": checks["prepared_Assets_versions"],
            "opening_rows": checks["opening_rows"], "filing_observation_groups": checks["FSDN_observation_groups"],
            "osap_rows_metadata": checks["OSAP_pair_rows"], "frozen_entry_still_refuses_overwrite": True}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))

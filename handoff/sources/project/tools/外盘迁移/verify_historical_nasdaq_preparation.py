"""Check frozen Nasdaq identity, price-route, and archive-index outputs in place."""

from contextlib import redirect_stdout
import csv
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def csv_rows(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def verify_manifest(root, manifest_name, receipt_name, digest_key):
    manifest = root / manifest_name
    assert digest(manifest) == read(root / receipt_name)[digest_key]
    report = read(manifest)
    refs = {Path(item["path"]): item for item in report["artifacts"]
            if item["relative_path"].startswith(("derived/", "evidence/"))}
    assert refs.keys() == {path for name in ("derived", "evidence")
                           for path in (root / name).rglob("*") if path.is_file()}
    for path, ref in refs.items():
        assert (path.stat().st_size, digest(path)) == (ref["bytes"], ref["sha256"]), path
    return report, len(refs)


def verify_routes(root):
    _, count = verify_manifest(root, "fixed_delivery_v1_manifest.json",
                               "fixed_delivery_v1_receipt.json", "manifest_sha256")
    sys.path.insert(0, str(root))
    spec = spec_from_file_location("nasdaq_original_route_checks", root / "verify_batch.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    receipt = root / "evidence/local_verification.json"
    previous = receipt.read_bytes()
    observed = []

    def capture(path, text, *args, **kwargs):
        assert path == receipt and not observed
        observed.extend(json.loads(text))
        return len(text)

    with patch.object(Path, "write_text", capture), redirect_stdout(StringIO()):
        module.main()
    assert observed == json.loads(previous) and receipt.read_bytes() == previous
    assert len(observed) == 9 and all(row["pass_check"] for row in observed)
    return {"files": count, "original_route_checks": len(observed), "price_route_rows": observed[-1]["route_rows"]}


def verify_archive(root):
    report, count = verify_manifest(root, "F3_fixed_manifest.json", "F3_fixed_receipt.json", "sha256")
    derived = root / "derived"
    checks = report["checks"]
    intervals = {row["claim_id"]: row for row in read(derived / "issuer_reported_intervals.json")}
    assert len(intervals) == checks["claims"] and not any(row["independently_complete_daily_eligibility"] for row in intervals.values())
    rows = csv_rows(derived / "claimed_interval_price_rows.csv")
    assert len(rows) == len({(row["claim_id"], row["date"], row["mode"]) for row in rows}) == checks["price_mode_date_rows"]
    for row in rows:
        interval = intervals[row["claim_id"]]
        assert interval["claimed_start"] <= row["date"] <= interval["data_preparation_end_cap"]
        assert row["source_filing_sha256"] == interval["source_sha256"]
    coverage = csv_rows(derived / "all_4315_coverage_overlay.csv")
    assert len(coverage) == len({row["ticker_request"] for row in coverage}) == checks["coverage_codes"]
    assert all(row["complete_historical_qualification"] == "False" for row in coverage)
    objects = csv_rows(derived / "archive_unique_objects.csv")
    aliases = csv_rows(derived / "archive_path_aliases.csv")
    bindings = {(row["sha256"], row["bytes"]): row["proposed_archive_path"] for row in objects}
    assert len(bindings) == checks["archive_objects"] and len(aliases) == checks["archive_aliases"]
    assert all(bindings[row["sha256"], row["bytes"]] == row["proposed_archive_path"] for row in aliases)
    freeze = subprocess.run([sys.executable, "-B", str(root / "verify_and_freeze.py")],
                            capture_output=True, text=True)
    assert freeze.returncode == 1 and freeze.stderr.strip() == "F3 already frozen;do not overwrite."
    return {"files": count, "claimed_interval_price_rows": len(rows), "coverage_codes": len(coverage),
            "archive_objects": len(objects), "archive_aliases": len(aliases)}


if __name__ == "__main__":
    source, target = map(Path, sys.argv[1:])
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = source.parent
    print(json.dumps(verify_routes(root) if (root / "verify_batch.py").exists() else verify_archive(root)))

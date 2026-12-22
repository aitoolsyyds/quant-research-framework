"""Verify frozen engineering results without recalculating factors or returns."""

import csv
from hashlib import file_digest
import json
from pathlib import Path
import sys

from pyarrow.parquet import ParquetFile


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def frozen(directory):
    manifest = read(directory / "FROZEN_DELIVERY.json")
    for item in manifest["files"]:
        path = directory / item.get("snapshot_path", item.get("path"))
        assert path.is_relative_to(directory)
        assert digest(path) == item["sha256"]
        if "bytes" in item:
            assert path.stat().st_size == item["bytes"]
    return manifest


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = next(parent for parent in source.parents if parent.name == "研究框架")
    deliveries = root / "deliveries"
    report = {}
    for version, delivery in ((1, "01"), (2, "02")):
        archive = deliveries / f"sharadar_adapter_20261201_{delivery}"
        frozen(archive)
        name = f"sharadar_engineering_v{version}"
        result = read(root / name / "RESULT.json")
        assert result == read(archive / name / "RESULT.json") and result["formal_research"] is False
        assert all(digest(root / name / file) == pin for file, pin in result["extracts"].items())
        assert all(check["status"] == "PASS" for check in result["checks"])
        report[f"adapter_v{version}_checks"] = len(result["checks"])

    batch = deliveries / "sharadar_batch_wiring_20261201_01"
    frozen(batch)
    outputs = batch / "sharadar_batch_runs/mom_wiring_v2"
    manifest = read(outputs / "manifest.json")
    assert manifest["formal_evaluation_executed"] is False and manifest["no_future_prices_used_for_label_plans"] is True
    for file, pin in manifest["files"].items():
        assert digest(outputs / file) == pin
    checks = read(outputs / "wiring_checks.json")
    assert all(row["status"] == "PASS" for row in checks["checks"])
    with (outputs / "scores.csv").open() as stream:
        assert sum(1 for _ in csv.DictReader(stream)) == manifest["score_rows"]
    assert ParquetFile(outputs / "research_labels/label_plans.parquet").metadata.num_rows == manifest["label_plan_rows"]
    assert read(batch / "sharadar_batch_runs/mom_wiring_v1/INTERRUPTED.json")["status"] == "interrupted_before_outputs"
    report.update(engineering_score_rows=manifest["score_rows"], label_plan_rows=manifest["label_plan_rows"])

    runner = deliveries / "research_runner_v4_20261201_01"
    reference = frozen(runner)["source_case_ref"]
    sys.path.insert(0, str(root))
    from readiness import bound_file

    bound_file(reference)
    state = read(runner / "runner_runs/20261201_v4_fixed_wait/run_status.json")
    assert state["status"] == "WAIT_DATA" and state["analysis_executed"] is False

    wealth = deliveries / "real_wealth_engineering_20261201_01"
    frozen(wealth)
    review = read(wealth / "真实财富案例独立读回.json")
    assert review["labels_read"] == 6 and review["formal_Nasdaq_or_predictive_result"] is False
    for version in (1, 2):
        directory = root / "research_labels" / f"engineering_AAPL2020_source_cases_v{version}"
        prior = read(directory / "manifest.json")
        for file, pin in prior["files"].items():
            assert digest(directory / file) == pin
    copy = wealth / "research_labels/engineering_AAPL2020_source_cases_v2"
    assert digest(copy / "manifest.json") == review["manifest_sha256"]
    assert digest(root / "research_labels/engineering_AAPL2020_source_cases_v2/manifest.json") == review["manifest_sha256"]
    return {**report, "runner_wait_preserved": True, "engineering_labels_in_receipt": review["labels_read"],
            "formal_evaluation_executed": False}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))

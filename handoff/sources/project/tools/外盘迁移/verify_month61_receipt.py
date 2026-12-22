"""Validate migrated calibration receipts against their original recovery payloads."""

from pathlib import Path
import sys

from verify_month61_calibration import check_part


def check_receipt(source, destination):
    if not source.is_symlink() or source.resolve(strict=True) != destination:
        raise ValueError("Receipt must resolve to the verified external copy")
    name = source.name
    if name not in {"baseline_receipt.json", "prefix_receipt.json", "resume_receipt.json"}:
        raise ValueError("Unexpected calibration receipt")
    run = source.parent
    if run.name != "real_calibration_v70":
        raise ValueError("Unexpected calibration run")
    sys.path.insert(0, str(run.parent))
    import runner

    phase = name.removesuffix("_receipt.json")
    receipt = runner.json.loads(runner.owned(source))
    manifest = runner.json.loads(runner.owned(run / "input/input_manifest.json"))
    identity = manifest["identity"]
    years = {key[0][:4] for key in runner.verify_targets(identity["targets"], identity["source_ids"], real=True)}
    prefix = {year for year in years if year <= runner.CUTOFF[:4]}
    proposed = prefix if phase == "prefix" else years
    runner.check(receipt["phase"] == phase and receipt["run_id"] == manifest["run_id"]
                 and set(receipt["completed"]) == proposed
                 and sum(item["keys"] for item in receipt["completed"].values()) == receipt["combined_scope_keys"],
                 "CALIBRATION_RECEIPT_SCOPE_OR_COUNT")
    branch = "baseline" if phase == "baseline" else "shards"
    for year, value in receipt["completed"].items():
        commit = run / branch / year / "commit.json"
        runner.check(runner.json.loads(runner.owned(commit)) == value, "CALIBRATION_RECEIPT_COMMIT_DRIFT")
        if phase == "prefix":
            resumed = runner.json.loads(runner.owned(run / "resume_receipt.json"))
            runner.check(resumed["completed"][year] == value, "A69_PREFIX_RECEIPT_DRIFT")
        check_part(commit, commit.resolve(strict=True))


if __name__ == "__main__":
    check_receipt(*map(Path, sys.argv[1:]))

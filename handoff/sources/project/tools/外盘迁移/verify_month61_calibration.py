"""Read a migrated MONTH61 calibration part using its original recovery verifier."""

from collections import defaultdict
import json
from pathlib import Path
import sys


def check_part(source, destination):
    if not source.is_symlink() or source.resolve(strict=True) != destination:
        raise ValueError("The original result must resolve directly to its migrated payload")
    year_dir = source.parent
    branch = year_dir.parent
    run = branch.parent
    if run.name != "real_calibration_v70" or branch.name not in {"baseline", "shards"}:
        raise ValueError("The migrated payload is not part of the known calibration")
    if source.name not in {"commit.json", "features.jsonl.gz"}:
        raise ValueError("Unexpected calibration artifact")

    sys.path.insert(0, str(run.parent))
    import runner

    manifest = json.loads((run / "input/input_manifest.json").read_text())
    identity = manifest["identity"]
    expected = defaultdict(set)
    for key in runner.verify_targets(identity["targets"], identity["source_ids"], real=True):
        expected[key[0][:4]].add(key)
    result = runner.verify_year(year_dir, year_dir.name, expected[year_dir.name], manifest["run_id"], existing=True)
    receipt_name = "baseline_receipt.json" if branch.name == "baseline" else "resume_receipt.json"
    receipt = json.loads((run / receipt_name).read_text())
    if result != receipt["completed"][year_dir.name]:
        raise ValueError("The original recovery read disagrees with the recorded receipt")


if __name__ == "__main__":
    check_part(*map(Path, sys.argv[1:]))

"""Check the original source binding and preserve the sealed F4 entry behavior."""

import csv
import gzip
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def verify(source, dest):
    assert source.resolve(strict=True) == dest.resolve(strict=True)
    root = source.parent.parent
    supplement = root.parent / "首对实验数据阻断补证_2026-11-30"
    f4_manifest = supplement / "F4_fixed_manifest.json"
    receipt = read(supplement / "F4_fixed_receipt.json")
    assert digest(f4_manifest) == receipt["manifest_sha256"]
    f4 = read(f4_manifest)
    ref, = [item for item in f4["reused_sources"] if item["path"] == str(source)]
    artifacts = {Path(row["path"]): row for row in f4["artifacts"]}
    for filename in ("verify_and_freeze.py", "prepare_factor_inputs.py", "derived/reused_input_bindings.json"):
        path = supplement / filename
        assert digest(path) == artifacts[path]["sha256"]

    f1 = read(root / "FINAL_SNAPSHOT.json")
    snapshot = Path(f1["path"])
    staged = snapshot / "derived" / source.name
    manifest = snapshot / "manifest.json"
    assert digest(manifest) == f1["source_manifest_sha256"]
    f1ref, = [item for item in read(manifest)["derived_artifacts"] if item["path"] == str(source)]
    observed = (source.stat().st_size, digest(source))
    assert observed == (ref["bytes"], ref["sha256"]) == (f1ref["bytes"], f1ref["sha256"])
    assert (staged.stat().st_size, digest(staged)) == observed
    gate = read(root / "derived/companyfacts_availability_gate.json")
    assert gate["source_sha256"] == observed[1]

    freeze = subprocess.run([sys.executable, "-B", str(supplement / "verify_and_freeze.py")],
                            capture_output=True, text=True)
    assert freeze.returncode == 1 and freeze.stderr.strip() == "F4 fixed;verify instead of overwriting"
    assert digest(f4_manifest) == receipt["manifest_sha256"]
    spec = spec_from_file_location("f4_original_vintage_reader", supplement / "prepare_factor_inputs.py")
    reader = module_from_spec(spec)
    spec.loader.exec_module(reader)
    assert reader.OLD / "derived/companyfacts_selected_vintages.csv.gz" == source
    with gzip.open(source, "rt", newline="") as stream:
        fields = csv.DictReader(stream).fieldnames
    assert {"cik", "concept", "acceptance_at_utc", "accn"} <= set(fields)
    return {"frozen_entry_still_refuses_overwrite": True, "frozen_manifests_unchanged": True,
            "working_and_frozen_digests_equal": True, "calculator_source_path_readable": True,
            "historical_gate_rows": gate["total_rows"]}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))

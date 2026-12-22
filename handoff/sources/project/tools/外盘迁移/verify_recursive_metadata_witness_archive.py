"""Keep the failed diagnostic witness readable without changing the pilot's evidence."""

from collections import Counter
import gzip
import json
from pathlib import Path
import sys


def read(path):
    return json.loads(path.read_bytes())


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    root = source.parent
    later = root.parent / "technical_recursive77_lockstep_cold_v2"
    sys.path.insert(0, str(root))
    from container import Metadata, checked, pin

    witness = read(root / "ROOT_QA_WITNESS_CLASSIFICATION.json")["file"]
    engineering = read(later / "ENGINEERING_QA_ARTIFACT.json")
    result = read(later / "RESULT.json")
    assert witness == engineering["artifact"] == result["old_engineering_QA_witness"]
    observed = pin(source)
    assert observed["bytes"] == witness["bytes"] and observed["sha256"] == witness["sha256"]
    assert engineering["outside_every_original_guard_root"] and not engineering["production_reference_matches"]
    assert all(not destination.is_relative_to(Path(path)) for path in engineering["original_guard_roots"])

    failed = read(checked(engineering["failed_native"]))
    original_launch = read(root / "native/pilot_metadata/pack.launch.json")
    assert original_launch["identity"] == failed["identity"] and failed["native_exit"] == -15
    assert not (root / "RESULT.json").exists()

    # Check the later run's separately bound successful storage verification.
    for ref in read(later / "RELEASE.json")["pins"]:
        checked(ref)
    terminal = read(later / "TERMINAL.json")
    assert read(checked(terminal["exit"]))["native_exit"] == 0
    assert read(checked(terminal["result"])) == result
    plan = read(checked(result["manifest"]))
    metadata = Metadata(result["container"], plan)
    assert len(metadata.documents) == result["metadata_docs"] == 309
    assert result["row_byte_comparisons"] == 428 and result["formal_credit"] == 0

    states = Counter()
    with gzip.open(source, "rb") as stream:
        try:
            for line in stream:
                row = json.loads(line)
                states[row["status"]] += 1
        except EOFError:
            pass
        else:
            raise AssertionError("The failed witness should have a truncated gzip tail")
    assert 0 < sum(states.values()) < result["row_byte_comparisons"]
    return {"readable_witness_rows_before_truncation": sum(states.values()),
            "witness_truncated_as_original": True, "first_exit": failed["native_exit"],
            "later_storage_metadata_docs": result["metadata_docs"],
            "later_storage_rows": result["row_byte_comparisons"], "formula_calls": 0}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))

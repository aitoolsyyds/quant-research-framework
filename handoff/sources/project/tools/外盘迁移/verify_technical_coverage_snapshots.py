"""Read completed technical coverage snapshots through the original reporting path."""

from hashlib import sha256
import json
from pathlib import Path
import sys

def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    current = json.loads((source.parent / "技术265进度_当前.json").read_text())
    latest = Path(current["snapshot"])
    assert latest.parent.parent == source and latest.is_file()
    report = (source.parent / "技术265进度统计.md").read_text()
    assert str(latest) in report
    results, incomplete = [], []
    for folder in sorted(source.iterdir()):
        assert folder.is_dir()
        path = folder / "SNAPSHOT.json"
        if not path.is_file():
            assert not list(folder.iterdir()), folder
            incomplete.append(folder.name)
            continue
        raw = path.read_bytes()
        row = json.loads(raw)
        assert row["status"] == "BOUNDED_METADATA_COVERAGE_STORAGE_SNAPSHOT_NOT_FORMAL_CREDIT"
        assert row["formal_credit"] == row["formula_calls"] == row["payload_reads"] == 0
        assert row["technical_full_denominator"] == current["denominator"]["keys"]
        assert row["records"] and row["totals"]["checked_keys"] <= row["totals"]["committed_keys"]
        results.append({"snapshot": folder.name, "rows": len(row["records"]), "sha256": sha256(raw).hexdigest(),
                        "bytes": len(raw)})
    assert latest.parent.name in {row["snapshot"] for row in results}
    return {"latest_snapshot": latest.parent.name, "snapshots": results, "empty_checkpoint_directories": incomplete,
            "reporting_denominator": current["denominator"], "no_formal_credit": True}

if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:])), ensure_ascii=False))

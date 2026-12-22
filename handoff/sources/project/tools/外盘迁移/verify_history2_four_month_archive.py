"""Replay the original History2 readback, keeping the accepted receipt immutable."""

from hashlib import file_digest
import importlib.util
import json
from pathlib import Path
import sys
from unittest.mock import patch


def read(path):
    return json.loads(path.read_text())


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    run = source.parent
    entry = run.parent / "recover.py"
    spec = importlib.util.spec_from_file_location("history2_recovery_entry", entry)
    recovery = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(recovery)
    sys.path.insert(0, str(recovery.ROLL))
    import rolling

    expected = run / "calculation/COMPARISON_READY.json"
    before = expected.read_bytes()
    original = json.loads(before)
    result = {}

    def save_only_in_memory(path, data):
        assert path == expected and not result
        result.update(data)

    with patch.object(rolling.w, "write", save_only_in_memory):
        recovery.phase("check", run)
    assert expected.read_bytes() == before
    assert {key: value for key, value in result.items() if key != "pid"} == {
        key: value for key, value in original.items() if key != "pid"
    }
    assert list(result["report"]) == list(recovery.MONTHS)
    assert result["status"] == "CHECKED" and not result["differences"] and result["effects"] is False
    ready = read(run / "prepared/READY.json")
    for name, ref in ready["members"].items():
        path = run / "prepared" / name
        with path.open("rb") as binary:
            assert path.stat().st_size == ref["bytes"] and file_digest(binary, "sha256").hexdigest() == ref["sha256"], path
    rows = sum(month["rows"] for month in result["report"].values())
    samples = sum(month["samples"] for month in result["report"].values())
    assert rows == ready["keys_prespecified"] == 19094 and samples == ready["samples_prespecified"] == 192
    return {"months": list(result["report"]), "rows": rows, "state_samples": samples,
            "finite_numeric_samples": sum(month["finite_compared"] for month in result["report"].values()),
            "original_comparison_unchanged": True, "original_source_reads": result["original_financial_source_reads"]}

if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:])), ensure_ascii=False))

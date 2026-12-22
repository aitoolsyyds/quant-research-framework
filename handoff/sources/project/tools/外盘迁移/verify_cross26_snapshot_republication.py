"""Read both immutable publication replays through their original archive paths."""

from hashlib import file_digest
import json
from pathlib import Path
import sys


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = source.parent
    original = json.loads((root / "PLAN.json").read_bytes())["cache_pins"]
    original_pins = {Path(row["path"]).stem: (row["bytes"], row["sha256"]) for row in original}
    assert len(original_pins) == len(original) == 7
    native = root / "native" / "037-existing-snapshot-replay-only"
    creators = []
    for kind in ("baseline", "candidate"):
        result = json.loads((root / f"{kind.upper()}_RESULT.json").read_bytes())
        assert result["status"] == "PASS_REAL_SEVEN_CACHE_FULL_PUBLICATION_REPLAY_NO_FACTOR"
        assert result["real_factor_calls"] == 0 and result["producer_memory_solved"] is False
        launch = json.loads((native / f"{kind}.launch.json").read_bytes())
        exit_receipt = json.loads((native / f"{kind}.exit.json").read_bytes())
        assert launch["identity"] == exit_receipt["identity"]
        assert exit_receipt["native_exit"] == 0
        files = list((root / f"{kind}_republication").glob("*.json"))
        assert len(files) == 7 and {path.stem for path in files} == set(original_pins)
        rows = {row["cache_name"]: row for row in result["files"]}
        assert set(rows) == set(original_pins)
        creators.append({name: row["creator"] for name, row in rows.items()})
        for path in files:
            row = rows[path.stem]
            assert row["full_document_binding_and_typed_transition_validated"] is True
            with path.open("rb") as stream:
                observed = (path.stat().st_size, file_digest(stream, "sha256").hexdigest())
            assert observed == (row["bytes"], row["content_sha256"]) == original_pins[path.stem]
    assert creators[0] == creators[1]
    return {"replay_files": 14, "replay_bytes": 2 * sum(size for size, _ in original_pins.values()),
            "original_cache_files": 7, "original_cache_reads": 0, "real_factor_calls": 0}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))

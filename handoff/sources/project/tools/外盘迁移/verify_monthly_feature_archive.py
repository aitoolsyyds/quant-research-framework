"""Replay the original readback of monthly features while preserving the archived receipt."""

import hashlib
import json
from pathlib import Path
import sys
from unittest.mock import patch


def main():
    old, new = map(Path, sys.argv[1:])
    if old.resolve(strict=True) != new.resolve(strict=True):
        raise ValueError("Original entry does not resolve to the checked archive")
    handoff = old.parent
    sys.path.insert(0, str(handoff))
    import readback

    old_receipt = handoff / "artifact_readback.json"
    expected = json.loads(old_receipt.read_text())
    recreated = {}

    def compare(path, text, *args, **kwargs):
        if path != old_receipt or recreated:
            raise ValueError(f"Unexpected output from the historical reader: {path}")
        recreated.update(json.loads(text))
        return len(text)

    with patch.object(Path, "write_text", compare):
        readback.main()
    assert expected == recreated and recreated["status"] == "PASS"
    manifest = json.loads((handoff / "consumer_interface.json").read_text())
    paths = [Path(entry["path"]) for entry in manifest["files"]]
    assert len(set(paths)) == len(paths) == 192
    assert all(path.is_relative_to(old) for path in paths)
    assert all(path.resolve(strict=True).is_relative_to(new.resolve(strict=True)) for path in paths)
    assert set(path.resolve(strict=True) for path in paths) == set(new.resolve().glob("*.parquet"))
    print(json.dumps({"periods": len(paths), "rows": sum(item["eligible"] for item in recreated["per_source"].values()),
                      "checks": recreated["passed"], "receipt_sha256": hashlib.sha256(old_receipt.read_bytes()).hexdigest()}))


if __name__ == "__main__":
    main()

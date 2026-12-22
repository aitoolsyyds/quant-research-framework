"""Offline receiver check for this release only. No imports from the snapshot."""
import hashlib
import json
from pathlib import Path

root = Path(__file__).resolve().parent
expected = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
actual = {}
for path in root.rglob("*"):
    if path.is_symlink() or path.is_junction():
        raise SystemExit(f"Unexpected redirect: {path}")
    if path.is_file() and path != root / "manifest.json":
        actual[path.relative_to(root).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
changes = sorted(k for k in actual.keys() | expected.keys() if actual.get(k) != expected.get(k))
if changes or not expected:
    raise SystemExit(f"Check failed: {changes}")
print(f"Verified {len(actual)} files. Handoff only. Research paused.")

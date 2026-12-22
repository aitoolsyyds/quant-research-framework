"""Validate a migrated benchmark metadata file against its original manifest."""

from hashlib import file_digest
import json
from pathlib import Path
import sys


def check(source, destination):
    if not source.is_symlink() or source.resolve(strict=True) != destination:
        raise ValueError("Benchmark entry does not resolve to the verified results copy")
    manifest = json.loads((source.parent / "manifest.json").read_text())
    if manifest["version"] != "engine-comparison-v1":
        raise ValueError("Unexpected benchmark manifest version")
    pin = manifest["control_files"][str(source)]
    with source.open("rb") as stream:
        digest = file_digest(stream, "sha256").hexdigest()
    if source.stat().st_size != pin["bytes"] or digest != pin["sha256"]:
        raise ValueError("Benchmark evidence differs from the original delivery manifest")


if __name__ == "__main__":
    check(*map(Path, sys.argv[1:]))

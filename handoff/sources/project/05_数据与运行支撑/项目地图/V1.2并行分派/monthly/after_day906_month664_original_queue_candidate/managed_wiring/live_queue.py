"""Rescan the original queues only when the approved coordinator stages this pair."""
from hashlib import sha256
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "preflight.py"
PIN = "6fc6ac6956bc5264c4b69307bc00ff770d34ca238b90c8ce3af2bd4b806c572b"

if __name__ == "__main__":
    data = SOURCE.read_bytes()
    if SOURCE.resolve() != SOURCE or sha256(data).hexdigest() != PIN:
        raise ValueError("ORIGINAL_DAY906_MONTH664_SCAN_CHANGED")
    namespace = {"__file__": str(SOURCE), "__name__": "_staged_original_queue"}
    exec(compile(data, str(SOURCE), "exec"), namespace)
    namespace["HERE"] = HERE
    sys.argv[:] = [str(SOURCE), "scan"]
    namespace["main"]()

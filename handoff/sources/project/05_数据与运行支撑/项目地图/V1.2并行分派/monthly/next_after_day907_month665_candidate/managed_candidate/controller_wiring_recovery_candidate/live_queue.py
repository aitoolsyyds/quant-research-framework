"""Run the original year heads scan into this controller directory."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[1] / "preflight.py"
PIN = "25b38f854adea808a7d31b466668d17b8454f77095c8f5fe197242247475e497"


if __name__ == "__main__":
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("ISOLATED_CURRENT_QUEUE_SCAN_REQUIRED")
    raw = SOURCE.read_bytes()
    if SOURCE.resolve() != SOURCE or sha256(raw).hexdigest() != PIN:
        raise ValueError("ORIGINAL_DAY907_MONTH665_QUEUE_SCAN_CHANGED")
    module = module_from_spec(spec_from_file_location("_latest_day907_month665_queue", SOURCE))
    exec(compile(raw, str(SOURCE), "exec"), vars(module))
    original, guard = module.original_entries(HERE)
    guard.read_guard(set())
    original.queue_scan()

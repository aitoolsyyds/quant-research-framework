"""Original metadata-only queue scan, scoped to this candidate's private output root."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import preflight as frozen_scan

if __name__ == "__main__":
    assert sys.argv[1:] == [] and sys.flags.isolated and sys.flags.dont_write_bytecode
    runner = frozen_scan.origin()
    runner.HERE = HERE
    frozen_scan.read_guard(set())
    runner.queue_scan()

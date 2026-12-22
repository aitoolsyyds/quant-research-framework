"""Run the original 01 CLI with the review candidate resolved at its native path."""
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
NATIVE = HERE.parent/"real_handoff.py"
CANDIDATE = HERE/"candidate"


if __name__ == "__main__":
    sys.path.insert(0, str(CANDIDATE))
    sys.argv[0] = str(NATIVE)
    candidate = CANDIDATE/NATIVE.name
    exec(compile(candidate.read_bytes(), str(NATIVE), "exec"),
         {"__name__": "__main__", "__file__": str(NATIVE)})

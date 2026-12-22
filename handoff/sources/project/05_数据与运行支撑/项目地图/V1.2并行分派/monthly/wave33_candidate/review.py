"""Recover or independently review both physical Wave33 products."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute as transfer_wave33

transfer_wave33(globals(), "review.py", (
    ("65790", "59502"), ("27084", "24400"), ("WAVE32", "WAVE33"),
), expanded=False)

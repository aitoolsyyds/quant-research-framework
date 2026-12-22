"""Run the original native branch drivers on the fixed Wave33 scopes."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute

execute(globals(), "native.py", (
    ("FROZEN, DAY, 65790, 72", "FROZEN, DAY, 59502, 72"),
    ("SCOPE=MONTH, YEAR=2017, BUCKET=36", "SCOPE=MONTH, YEAR=2017, BUCKET=43"),
))

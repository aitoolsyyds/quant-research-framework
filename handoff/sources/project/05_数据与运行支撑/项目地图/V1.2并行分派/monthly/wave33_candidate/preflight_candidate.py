"""Verify or stage the exact pair without shared production or formal changes."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute

execute(globals(), "preflight_candidate.py", (("WAVE32_PAIR_RESOURCE_BUDGET", "WAVE33_PAIR_RESOURCE_BUDGET"),),
        expanded=False)

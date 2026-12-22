"""Run the original two branches only through the admitted parent descriptor."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import execute

execute(globals(), (
    ("FROZEN, DAY, 62598, 72", "FROZEN, DAY, 67032, 72"),
    ("SCOPE=MONTH, YEAR=2017, BUCKET=31", "SCOPE=MONTH, YEAR=2017, BUCKET=33"),
))

"""Route the staged scopes through the original daily and monthly native code."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import execute

execute(globals(), (
    ("FROZEN, DAY, 70614, 72", "FROZEN, DAY, 62598, 72"),
    ("SCOPE=MONTH, YEAR=2016, BUCKET=43", "SCOPE=MONTH, YEAR=2017, BUCKET=31"),
))

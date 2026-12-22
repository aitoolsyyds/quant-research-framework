"""Keep the original branch drivers and bind the two exact Wave32 scopes."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute

execute(globals(), (
    ("FROZEN, DAY, 67032, 72", "FROZEN, DAY, 65790, 72"),
    ("SCOPE=MONTH, YEAR=2017, BUCKET=33", "SCOPE=MONTH, YEAR=2017, BUCKET=36"),
))

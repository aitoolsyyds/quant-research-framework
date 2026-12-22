"""Run the original two authorized native A/B branches under their exact job."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import bind

bind(globals(), "native.py", (
    ("FROZEN, DAY, 59502, 72", "FROZEN, DAY, 61818, 72"),
    ("SCOPE=MONTH, YEAR=2017, BUCKET=43", "SCOPE=MONTH, YEAR=2018, BUCKET=43"),
))

"""Use the original isolated monthly adapter for the signed 33/2018 case."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import bind

bind(globals(), "month_adapter.py")

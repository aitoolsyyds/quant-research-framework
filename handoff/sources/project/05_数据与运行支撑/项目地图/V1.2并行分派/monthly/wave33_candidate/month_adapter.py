"""Retain the monthly private lease and its inherited shared descriptor."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import execute

execute(globals(), "month_adapter.py")

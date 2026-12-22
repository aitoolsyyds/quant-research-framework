"""Pinned names for the next joint parent and monthly worker."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read, seal

MONTH = 'month61.36.2016'
DAY = 'other39-daily6.59.2023'
CONTRACT = HERE/'PAIR_CONTROL_BOUND.json'

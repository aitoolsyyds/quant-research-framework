"""Exact monthly scope and observed shared-lease predecessor artifacts."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY,REAL_LOCK,checked,need,pin,read,seal
from queue_gate import STD

CONTRACT = HERE/'PAIR_CONTROL.json'
MONTH,DAY = 'month61.33.2015','other39-daily6.55.2023'
FISCAL = STD/'MODERATOR_LIVE_WAIT.json'

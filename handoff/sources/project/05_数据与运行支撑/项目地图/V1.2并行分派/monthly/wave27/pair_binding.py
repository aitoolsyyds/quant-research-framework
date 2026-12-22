"""Pinned names for the next joint parent and monthly worker."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read, seal

MONTH = 'month61.33.2016'
PRIOR = 'other39-daily6.57.2023'
FISCAL_SCOPE = 'fiscal162.201810.201811'
FISCAL = LANES/'fiscal/wave16'
CROSS = LANES/'cross26'
CONTRACT = HERE/'PAIR_CONTROL_BOUND.json'
RELEASE = HERE/'RELEASE.json'
SCHEMA = 'MONTH61_33_2016_DAILY58_JOINT_PARENT_V1'
ISSUER = 'REF_REDACTED'

CROSS_SCOPE = 'cross26.00.2016.segment.064_072'
DAY = 'other39-daily6.58.2023'
FISCAL_KEYS = 773388

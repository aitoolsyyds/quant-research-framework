"""Pinned names for the next joint parent and monthly worker."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read, seal

MONTH = 'month61.36.2016'
PRIOR = 'other39-daily6.58.2023'
FISCAL_SCOPE = 'fiscal162.201812.201901'
FISCAL = LANES/'fiscal/wave17'
CROSS = LANES/'cross26'
CONTRACT = HERE/'PAIR_CONTROL_BOUND.json'
RELEASE = HERE/'RELEASE.json'
SCHEMA = 'MONTH61_36_2016_DAILY59_JOINT_PARENT_V1'
ISSUER = 'REF_REDACTED'

CROSS_SCOPE = 'cross26.00.2016.segment.080_088'
DAY = 'other39-daily6.59.2023'
FISCAL_KEYS = 768366

CROSS_NEXT = 'cross26.00.2016.segment.096_104'

"""Pinned names for the next joint parent and monthly worker."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read, seal

MONTH = 'month61.43.2015'
PRIOR = 'other39-daily6.56.2023'
FISCAL_SCOPE = 'fiscal162.201808.201809'
FISCAL = LANES/'fiscal/wave15'
CROSS = LANES/'cross26'
CONTRACT = HERE/'PAIR_CONTROL_BOUND_V2.json'
RELEASE = HERE/'RELEASE_V2.json'
SCHEMA = 'MONTH61_43_2015_JOINT_PARENT_V2'
ISSUER = 'REF_REDACTED'

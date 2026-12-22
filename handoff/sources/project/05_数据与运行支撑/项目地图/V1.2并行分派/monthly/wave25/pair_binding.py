"""Exact identities shared by the versioned joint controller and monthly worker."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read, seal

MONTH = 'month61.36.2015'
DAY = 'other39-daily6.56.2023'
PRIOR = 'other39-daily6.55.2023'
TECH = 'price265_std5_v3_2010_03_192707'
FISCAL_SCOPE = 'fiscal162.201806.201807'
FISCAL = LANES/'fiscal/wave14'
CONTRACT = HERE/'PAIR_CONTROL_V3.json'
RELEASE = HERE/'RELEASE_V3.json'
ISSUER = 'REF_REDACTED'
SCHEMA = 'MONTH36_2015_DAILY56_2023_PAIR_V3'
DECISION = 'RUN_MONTH36_2015_AND_DAILY56_2023_AFTER_VERIFIED_RELEASE'

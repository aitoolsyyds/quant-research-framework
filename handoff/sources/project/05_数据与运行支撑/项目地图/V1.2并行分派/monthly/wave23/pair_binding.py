"""Keep Wave22's frozen contract and owners while placing the revised controller here."""
from pathlib import Path
from dependency_audit import FISCAL as FISCAL_LANE,HERE,LANES,W22,checked,need,pin,read,seal
from pair_parent import PY,REAL_LOCK

CONTRACT = W22/'PAIR_CONTROL.json'
MONTHLY = HERE.parent
DAY,MONTH = 'other39-daily6.54.2023','month61.43.2014'
FISCAL = FISCAL_LANE/'run-001/final_live_readback.json'

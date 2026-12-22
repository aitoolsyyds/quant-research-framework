"""Check the original April/May fiscal exits and journal transition."""
from reuse import execute

execute(globals(), (
    ("COUNTS = (768852, 5832)", "COUNTS = (773226, 5832)"),
    ("TOTALS = (112, 43072236)", "TOTALS = (114, 43845462)"),
    ("PASS_FISCAL_201902_201903_OFFICIAL", "PASS_FISCAL_201904_201905_OFFICIAL"),
    ("PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE18_EVIDENCE",
     "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE19_EVIDENCE"),
))

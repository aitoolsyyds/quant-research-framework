"""Pin the 60 new reference calculations to confirmed XNAS calendar times."""
import csv
from datetime import datetime,timedelta
import gzip
import io
import json
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import doc,pin,read,save

HISTORY=HERE.with_name("history2_shared_201001_v1")
a73=doc(pin(HISTORY/"BETA_NEXT_MINIMUM.json"))
earlier=doc(a73["formula_input_contract"])
cross=doc(earlier["coverage"]["lane08_cache"])
ref=next(x for x in cross["files"] if x["path"].endswith("/XNAS_alias_schedule_1971_2026.csv.gz"))
planpin=pin(HERE/"FULL_337_MONTH_INPUT_PLAN.json")
plan=doc(planpin)
raw=list(csv.DictReader(io.StringIO(gzip.decompress(read(ref)).decode())))
month_ends={}
for i,row in enumerate(raw[:-1]):
    month_ends[row["session_date"][:7]]=i
clocks={}
for m in plan["new_spool_months"]:
    i=month_ends[m]
    d,decision=raw[i:i+2]
    close=datetime.fromisoformat(d["close"])
    following=datetime.fromisoformat(decision["close"])
    assert close.utcoffset() is not None and following.utcoffset() is not None and following>close
    assert d["session_date"][:7]==m and decision["session_date"][:7]>m
    clocks[m]=dict(observation_last_XNAS=d["session_date"],observed_model_close=close.isoformat(),
         next_XNAS_session=decision["session_date"],reference_month_complete_at=following.isoformat(),
         Nasdaq_target_signal_at=(following+timedelta(seconds=1)).isoformat(),
         actual_published_at=None,actual_available_at=None)
assert len(clocks)==60 and clocks["2025-12"]["next_XNAS_session"]=="2026-01-02"
print(json.dumps(save(HERE/"NEW_MONTH_CLOCKS.json",dict(input_plan=planpin,calendar=ref,new_months=clocks,
   real_quotes_opened=0, no_tail_or_effects=True)),ensure_ascii=False))

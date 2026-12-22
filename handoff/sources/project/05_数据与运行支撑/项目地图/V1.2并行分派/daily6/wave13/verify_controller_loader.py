"""Use the actual installed parent's file loader in isolated Python."""
import importlib.util
import json
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
PARENT=HERE.parents[1]/"monthly/wave19/installed/month-daily-pair-receipt-v2/pair_parent.py"
spec=importlib.util.spec_from_file_location("_actual_paired_loader",PARENT)
parent=importlib.util.module_from_spec(spec)
spec.loader.exec_module(parent)
assert sys.flags.isolated==1 and str(HERE) not in sys.path
daily=parent.load("_day55_controller_entry", HERE/"launch55.py")
assert daily.prospective_binding()==daily.S.read(daily.MATERIAL)
facts=daily.predecessor_facts()
assert facts==daily.S.read(HERE/"PREDECESSOR_EVIDENCE.json")
assert not daily.BOARD.exists() and not (HERE/"launch-owner.lock").exists()
print(json.dumps({"status":"PASS_ACTUAL_CONTROLLER_ISOLATED_FILE_LOAD","loader":daily.S.pin(PARENT),
                  "launcher":daily.S.pin(HERE/"launch55.py"),"stage":daily.S.pin(daily.MATERIAL),
                  "pair_binding":daily.S.pin(HERE/"PAIR_DAILY_BINDING.json"),
                  "production_started":False,"shared_lock_acquired":False},ensure_ascii=False))

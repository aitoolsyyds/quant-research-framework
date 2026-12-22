"""Use the workspace modules with the upstream test harness's isolated authorities."""
from importlib import import_module
from pathlib import Path
from unittest.mock import patch
import runpy
import sys

wave = Path(__file__).resolve().parents[1]
project = wave.parents[4]
portal = project / "05_数据与运行支撑/Investment_OS_2.0"
sys.path.insert(0, str(portal))
for name in ("domains.data_support.close_batches",
             "domains.user_config.managed_close",
             "domains.historical_performance.managed_close",
             "domains.historical_performance.managed_batch_close", "serve"):
    module = import_module(name)
    assert Path(module.__file__).resolve().is_relative_to(portal)
donor = wave / "isolated_entry.py"
if len(sys.argv) == 3 and sys.argv[1] == "seed-cash":
    fixture = runpy.run_path(str(donor), run_name="isolated_cash_seed")
    fixture["adjust_source_roots"]()
    native = fixture["native"]
    stage = native.replay.stage_native

    def cash_events(db, prepared, run):
        previous = None
        for index, row in enumerate(prepared.events):
            row.update(cash="1000.00", positions={}, fees_to_date="0.00", previous_ledger_id=previous)
            row.pop("ledger_id")
            previous = native.engine.hash_body(row)
            row["ledger_id"] = previous
        stage(db, prepared, run)

    with patch.object(native.replay, "stage_native", cash_events):
        fixture["seed"](Path(sys.argv[2]).resolve(), False)
else:
    runpy.run_path(str(donor), run_name="__main__")

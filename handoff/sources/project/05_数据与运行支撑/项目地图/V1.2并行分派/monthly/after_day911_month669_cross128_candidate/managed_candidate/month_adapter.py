"""Bind the original annual compute and fixed-B adapter to the exact private owner."""
import os
from pathlib import Path
import sys

from contract import BRANCHES, MONTH, MONTH_OWNER, checked, contract, load, need, read

if __name__ == "__main__":
    owner, phase, scope = sys.argv[1:]
    need((owner, scope) == (str(MONTH_OWNER), MONTH) and phase in ("compute", "check"),
         "MONTH_EXACT_PRIVATE_SCOPE")
    node = read(MONTH_OWNER / f"{MONTH}.native_plan.json")
    need(os.environ.get("PIPELINE_TASK_ID") == MONTH and os.environ.get("PIPELINE_TASK_IDENTITY") == node["identity"]
         and os.environ.get("PIPELINE_ATTEMPT") == "1" and os.environ.get("PIPELINE_RUN_MODE") == "fresh",
         "MONTH_ORIGINAL_SUPERVISOR_ENV")
    engine = load("_wave29_month_original_adapter", checked(contract()[2]["month_adapter_engine"]))
    engine.HERE = BRANCHES
    engine.__file__ = str(Path(__file__).resolve())
    engine.main()

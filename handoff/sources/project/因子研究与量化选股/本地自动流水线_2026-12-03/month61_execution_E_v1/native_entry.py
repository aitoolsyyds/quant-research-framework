"""Use the existing first annual binding with a real independent native worker attempt."""
import json
import os
from pathlib import Path
import sys

HOME = Path(__file__).resolve().parent
PIPE = HOME.parent
sys.path.insert(0, str(PIPE / "month61_first_batch_adoption_v1"))
import annual_entry as first
import annual
sys.path.insert(0, str(PIPE / "scheduler_v2"))
from contracts import digest
from processes import process_identity

phase = sys.argv[1]
plan = json.loads((HOME / "native_14_2010.json").read_bytes())
scope = plan["task"]["id"]
root = HOME / "native_state"
directory = root / "attempts" / scope / f"{phase}-001"
receipt = directory / "receipt.json"
annual.need(phase in ("compute", "check") and scope == "month61.14.2010" and
            os.environ["PIPELINE_TASK_ID"] == scope and
            os.environ["PIPELINE_TASK_IDENTITY"] == plan["identity"] and
            os.environ["PIPELINE_ATTEMPT"] == "1" and
            os.environ["PIPELINE_RUN_MODE"] == "fresh" and
            os.environ["PIPELINE_RECEIPT"] == str(receipt) and not receipt.exists(),
            "EXACT_STANDALONE_NATIVE_ATTEMPT")
launch = json.loads((directory / "worker_launched.json").read_bytes())
command = plan["task"]["command" if phase == "compute" else "check_command"]
annual.need(launch["pid"] == launch["pgid"] == os.getpgrp() and
            process_identity(launch["pid"]) == (launch["pgid"], launch["start_identity"]) and
            launch["argv_sha256"] == digest(command), "LIVE_OWNED_NATIVE_WORKER")
adoption_path = Path(plan["adoption"]["path"])
adoption, policy, inventory, row = annual.approval(adoption_path, plan["adoption"]["sha256"], scope, "annual")
loaded = first.bind_annual(policy, inventory, row)
env = dict(task=scope, identity=plan["identity"], mode="fresh", index=1,
           directory=directory, receipt=receipt, settled_compute=1)
out = Path(plan["task"]["outputs"][0])
annual.need(out == HOME / "runs" / scope, "EXCLUSIVE_MONTH61_RESULT_DIRECTORY")
(annual.produce if phase == "compute" else annual.independent)(scope, out, env, adoption, policy, loaded)

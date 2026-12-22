"""Bind the frozen annual calculation/check to the already prepared remaining years."""
import ast
import json
import os
from pathlib import Path
import sys

HOME = Path(__file__).resolve().parent
PIPE = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/本地自动流水线_2026-12-03')
sys.path.insert(0, str(PIPE / "month61_first_batch_adoption_v1"))
import annual_entry as first
import annual
from controls import bound, doc, read
sys.path.insert(0, str(PIPE / "scheduler_v2"))
from contracts import digest
from processes import process_identity

phase, scope = sys.argv[1:]
node = json.loads((HOME / (scope + ".check_retry_plan.json")).read_bytes())
bucket, year = annual.scope_slot(scope)
annual.need((bucket,year) in {(27,2024),(27,2025),(30,2024),(30,2025)} and 2010 <= year <= 2025 and node["task"]["id"] == scope,
            "EXACT_REMAINING_YEAR")
directory = HOME / "native_state/attempts" / scope / f"{phase}-002"
receipt = directory / "receipt.json"
annual.need(phase in ("compute", "check") and os.environ["PIPELINE_TASK_ID"] == scope and
    os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"] and
    os.environ["PIPELINE_ATTEMPT"] == "2" and os.environ["PIPELINE_RUN_MODE"] == "fresh" and
    os.environ["PIPELINE_RECEIPT"] == str(receipt) and not receipt.exists(), "OWNED_NATIVE_ATTEMPT")
launch = json.loads((directory / "worker_launched.json").read_bytes())
command = node["task"]["command" if phase == "compute" else "check_command"]
annual.need(launch["pid"] == launch["pgid"] == os.getpgrp() and
    process_identity(launch["pid"]) == (launch["pgid"], launch["start_identity"]) and
    launch["argv_sha256"] == digest(command), "LIVE_NATIVE_WORKER")

adoption = node["execution_scope"]
policy = bound(adoption)
inventory = bound(policy["inventory"])
row, = (r for r in inventory["rows"] if (r["bucket"], r["year"]) == (bucket, year))
annual.need(row["route"] == "HELD_OVERLAY_ORDINARY_INPUT" and row["overlay_keys"] > 0 and
    scope in policy["annual"] and policy["effects"] is False, "EXACT_PENDING_ORDINARY_YEAR")

annual.need(row['legacy_start_evidence'] is None, 'EXACT_UNSTARTED_OVERLAY_SCOPE')
annual.need(read(PIPE / 'month61_autonomous_v1/annual.py')[0] == policy['code']['annual'], 'FROZEN_ANNUAL_BINDING')
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/month61_overlay_adoption_v1')
import annual_binding
loaded = annual_binding.bind(scope, adoption, policy, inventory, row)
env = dict(task=scope, identity=node["identity"], mode="fresh", index=2,
           directory=directory, receipt=receipt, settled_compute=1)
out = Path(node["task"]["outputs"][0])
annual.need(out == HOME / "runs" / scope, "EXCLUSIVE_RESULT")
annual.need(phase == 'check' and scope == 'month61.27.2024', 'EXACT_CHECK_ONLY_RETRY')
import comparison_extension
comparison_extension.install(loaded)
if phase == 'compute':
    import production_input
    production_input.install(loaded[0],node)
(annual.produce if phase == "compute" else annual.independent)(scope, out, env, adoption, policy, loaded)

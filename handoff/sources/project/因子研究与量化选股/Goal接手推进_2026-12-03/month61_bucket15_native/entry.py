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
node = json.loads((HOME / (scope + ".native_plan.json")).read_bytes())
bucket, year = annual.scope_slot(scope)
annual.need(bucket == 15 and 2010 <= year <= 2025 and node["task"]["id"] == scope,
            "EXACT_REMAINING_YEAR")
directory = HOME / "native_state/attempts" / scope / f"{phase}-001"
receipt = directory / "receipt.json"
annual.need(phase in ("compute", "check") and os.environ["PIPELINE_TASK_ID"] == scope and
    os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"] and
    os.environ["PIPELINE_ATTEMPT"] == "1" and os.environ["PIPELINE_RUN_MODE"] == "fresh" and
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
annual.need(row["route"] == "WAIT_B101_EXPECTATION_AND_ADOPTION" and not row["overlay_keys"] and
    scope in policy["annual"] and policy["effects"] is False, "EXACT_PENDING_ORDINARY_YEAR")

raw_pin, raw = read(PIPE / "month61_autonomous_v1/annual.py")
annual.need(raw_pin == policy["code"]["annual"], "FROZEN_ANNUAL_BINDING")
binding, = (n for n in ast.parse(raw).body if isinstance(n, ast.FunctionDef) and n.name == "binding")
source = ast.get_source_segment(raw.decode(), binding)
for old, new in {
    'home.name == f"bucket_{bucket:02}" and home.parent.parent == B101': "home == E_ORACLE_HOME",
    'Path(chooser["oracle_scope"]["path"]).parent == CTL': 'Path(chooser["oracle_scope"]["path"]) == E_ORACLE_PLAN',
}.items():
    annual.need(source.count(old) == 1, "EXACT_OWNED_ORACLE_BINDING")
    source = source.replace(old, new)
annual.E_ORACLE_HOME = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/month61_remaining_preparation/bucket_15')
annual.E_ORACLE_PLAN = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/month61_remaining_preparation/bucket_15/execution_scope.json')
original_module = annual.module


def module(name, path, expected, include=None):
    result = original_module(name, path, expected, include)
    if name == "_month61_checker":
        first.ORACLE_HOME = annual.E_ORACLE_HOME
        first.PROOF_STATUS = "OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY"
        first.owned_context(result, expected)
    return result


annual.module = module
exec(compile(source, str(raw_pin["path"]) + ":remaining_owned_oracle", "exec"), vars(annual))
loaded = annual.binding(scope, adoption, policy, inventory, row)
env = dict(task=scope, identity=node["identity"], mode="fresh", index=1,
           directory=directory, receipt=receipt, settled_compute=1)
out = Path(node["task"]["outputs"][0])
annual.need(out == HOME / "runs" / scope, "EXCLUSIVE_RESULT")
(annual.produce if phase == "compute" else annual.independent)(scope, out, env, adoption, policy, loaded)

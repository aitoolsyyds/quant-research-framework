"""Seal the exact next daily/monthly pair and replay its three native plans."""
import json
from pathlib import Path
import shutil
import subprocess
import sys

import preflight as preview

HERE = Path(__file__).resolve().parent
PARALLEL = HERE.parents[1]
ROOT = PARALLEL.parents[2]
FACTOR = ROOT / "因子研究与量化选股"
PREVIOUS = HERE.with_name("wave29")
FISCAL = PARALLEL / "fiscal/wave19/production_candidate"
DAY = "other39-daily6.61.2023"
MONTH = "month61.31.2017"
DAY_OWNER = FACTOR / "V1.2全量验收/daily6_wave19_61_2023_run_001"
MONTH_OWNER = HERE / "pair_controller_candidate/branches" / MONTH
PROOF = HERE / "PAIR_INPUTS.json"


def pinned(ref):
    return preview.read(preview.checked(ref))


def replay_plan(source, scope):
    argv = source["argv"]
    assert argv[-1] == "plan"
    expected = pinned(source["stdout"])
    assert expected["dry_run"]
    cwd = source.get("cwd") or Path(argv[5]).parent
    execution = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=30, check=True)
    actual = json.loads(execution.stdout)
    assert actual == expected
    assert actual["tasks"][0]["id"] == scope
    return {"argv": argv, "cwd": str(cwd), "returncode": execution.returncode,
            "scope": scope, "original_output": source["stdout"]}


def build():
    snapshot = preview.H.raw_formal()
    prior_pair, previous_day, _ = preview.verify_pair(snapshot)
    refs = {key: preview.pin(HERE / filename) for key, filename in {
        "daily": "DAILY_PREFLIGHT.json", "monthly": "MONTH_PREFLIGHT.json", "queue_scan": "QUEUE_SCAN.json"
    }.items()}
    daily, monthly, queue = (pinned(refs[key]) for key in ("daily", "monthly", "queue_scan"))
    assert preview.formal_pins(snapshot) == queue["formal_three_books"]
    assert (daily["scope"], monthly["scope"]) == (DAY, MONTH)
    assert queue["daily"]["first_unposted"] == DAY
    assert queue["monthly"]["unowned_in_frozen_order"][0] == MONTH
    assert queue["daily"]["previous_pair"] == previous_day["pair"]
    assert not any(path.exists() or path.is_symlink() for path in (DAY_OWNER, MONTH_OWNER))
    assert DAY_OWNER.is_relative_to(FACTOR) and MONTH_OWNER.is_relative_to(HERE)

    daily_source = daily["original_plan"]
    day_plan = daily_source["original"]
    checked_daily = pinned(day_plan["dry_runs"]["exact_registry"]["exit"])
    orig = pinned(checked_daily["launch"]) | {"stdout": checked_daily["log"]}
    control = pinned(monthly["control"])
    month_node = pinned(control["month"]["node"])["task"]
    month_readset = pinned(control["month"]["year_readset"])
    assert control["installed"] == daily_source["installed"]
    assert (month_node["id"], month_node["resume_policy"], month_node["max_attempts"]) == (MONTH, "checkpoint", 1)
    daily_inputs = daily["frozen"]["input_refs"]
    month_inputs = (month_readset["prepared_payloads"] + month_readset["public_references"]
                    + month_readset["B_payloads"])
    assert {ref["path"] for ref in daily["frozen"]["cache"]}.isdisjoint(
        ref["path"] for ref in month_readset["prepared_payloads"])
    for ref in daily_inputs + month_inputs:
        preview.checked(ref)
    plans = {
        "daily_original": replay_plan(orig, DAY),
        "daily_installed": replay_plan(daily_source["installed_exit"], DAY),
        "monthly_installed": replay_plan(pinned(control["native_empty_plan"]), MONTH),
    }
    fiscal_refs = {key: preview.pin(FISCAL / path) for key, path in {
        "admission": "run-001/admission.json", "parent": "controller_launch/LAUNCH.json",
        "compute": "run-001/compute.launch.json", "staging": "STAGING.json"
    }.items()}
    fiscal_stage, parent, admission, compute = (pinned(fiscal_refs[key])
                                                for key in ("staging", "parent", "admission", "compute"))
    lock = preview.R.LOCK.stat()
    shared = {"path": str(preview.R.LOCK), "device": lock.st_dev, "inode": lock.st_ino}
    assert fiscal_stage["shared_lock"] == shared
    assert fiscal_stage["scope"] == parent["scope"] == "fiscal162.201904.201905"
    assert parent["pid"] == admission["pid"] and parent["staged"] == admission["staged"] == fiscal_refs["staging"]
    assert (compute["heavy_lock_device"], compute["heavy_lock_inode"]) == (lock.st_dev, lock.st_ino)
    private = Path(control["month"]["private_lock"])
    private_state = private.stat()
    assert (private_state.st_dev, private_state.st_ino) != (lock.st_dev, lock.st_ino)
    previous = preview.read(PREVIOUS / "RESULT.json")
    resources = previous["resource"]["expected_caps"]
    assert shutil.disk_usage(HERE).free >= resources["disk_reserve"] + resources["output_bytes"]
    assert preview.H.raw_formal() == snapshot
    assert not any(path.exists() or path.is_symlink() for path in (DAY_OWNER, MONTH_OWNER))
    return {
        "status": "BOTH_FROZEN_PLANS_REPLAYED_AND_PRIVATE_PATHS_BOUND",
        "pair": [DAY, MONTH], "source_controller": previous["source_controller"],
        **refs, "original_pair_release": previous["original_pair_release"],
        "previous_pair_formal": preview.pin(PREVIOUS / "MODERATOR_RECOVERED_PAIR_FORMAL_POST.json"),
        "previous_axes": prior_pair["after"], "plans": plans,
        "daily_owner": str(DAY_OWNER), "monthly_owner": str(MONTH_OWNER),
        "month_private_lock": str(private), "resources": resources,
        "input_hashes_checked": {"daily": len(daily_inputs), "monthly": len(month_inputs)},
        "fiscal": {"scope": fiscal_stage["scope"], "refs": fiscal_refs, "parent_pid": parent["pid"],
                   "compute_pid": compute["pid"], "shared_lock": shared},
        "production_started": False, "formal_write": False,
    }


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] in (["stage"], ["verify"])
    result = build()
    if sys.argv[1] == "stage":
        preview.seal(PROOF, result)
    else:
        assert preview.read(PROOF) == result
    print(result["status"], result["pair"], result["input_hashes_checked"])

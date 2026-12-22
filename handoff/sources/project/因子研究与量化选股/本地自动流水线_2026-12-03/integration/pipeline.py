"""Single local entry to the disabled production plan and allowed readback tasks."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile

from build import HERE, checked, control, require


def publish_status(bundle, binding):
    raw = control(bundle/"state/status.json")[0]
    catalog = checked(binding["outputs"]["scope_catalog"])
    inventory = checked(binding["upstream_controls"]["D_inventory"])
    full = checked(binding["outputs"]["plan_config"])
    ids = {task["id"] for task in full["tasks"]}
    by_family = {}
    for name, group in catalog["families"].items():
        rows = [row for row in inventory["work"] if row["family"] == name]
        bound = sum(row.get("registered_task") in ids for row in rows)
        aliases = ("PRICE265", "PRICE188", "PRICE265-QUAL") if name == "PRICE265" else (name,)
        by_family[name] = {
            "definitions": group["source_count"], "components": group["component_count"],
            "formal_work_units": len(rows), "work_units_without_direct_binding": len(rows)-bound,
            "registered_fresh_candidates_disabled": len(group["registered_fresh_candidates"]),
            "registered_existing_readbacks": len(group["registered_existing_readbacks"]),
            "this_ledger_reused_tasks": sum(raw["families"].get(f, {}).get("counts", {}).get("reused", 0) for f in aliases),
            "next_step": group["next_step"],
        }
    coverage = {
        "supported_definitions": sum(row["definitions"] for row in by_family.values()),
        "formal_components": sum(row["components"] for row in by_family.values()),
        "formal_work_units": len(inventory["work"]), "registered_tasks": len(ids),
        "formal_work_units_without_direct_task_binding": sum(
            row["work_units_without_direct_binding"] for row in by_family.values()),
        "registered_fresh_candidates_disabled": binding["fresh_candidates_registered"],
        "enabled_fresh_production_tasks": 0, "registered_existing_readbacks": binding["registered_readbacks"],
        "this_ledger_readbacks": raw["counts"]["total"], "this_ledger_reused_tasks": raw["counts"]["reused"],
        "overall_full_scope_complete": False, "families": by_family,
        "scope_catalog": binding["outputs"]["scope_catalog"],
    }
    require([coverage[k] for k in ("supported_definitions","formal_components","formal_work_units","registered_tasks")]
            == [527,578,1928,94], "formal axis drift")
    queued = [{"id":key,"state":"pending","detail":"本轮范围内已登记的只读复核"}
              for key in raw.get("pending_queue", [])]
    resources = raw["resources"] | {
        "全域研究定义数": coverage["supported_definitions"], "全域输出分量数": coverage["formal_components"],
        "全域计划工作单元数": coverage["formal_work_units"],
        "全域计划中未直接绑定任务的工作单元数": coverage["formal_work_units_without_direct_task_binding"],
        "整合登记任务数": coverage["registered_tasks"], "生产启用任务数": 0,
        "当前快照的任务计数口径": "仅此轮有限只读复核账本，不能作为全域完成率",
    }
    for name, f in by_family.items():
        resources[name+" 全域／本轮口径"] = (
            f"计划 {f['formal_work_units']}，未直接绑定 {f['work_units_without_direct_binding']}，"
            f"禁用生产候选 {f['registered_fresh_candidates_disabled']}，"
            f"本轮已复用 {f['this_ledger_reused_tasks']}。")
    projected = raw | {"resources": resources, "queued_tasks": queued, "full_scope_inventory": coverage}
    target = bundle/"progress_status.json"
    with NamedTemporaryFile(dir=bundle, prefix=".progress_status.", delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write((json.dumps(projected, ensure_ascii=False, sort_keys=True, indent=2)+"\n").encode())
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temp, target)
        finally:
            if temp.exists():
                temp.unlink()
    print(json.dumps({"path":str(target), "full_scope_inventory":coverage}, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, default=HERE/"bundle_v1")
    parser.add_argument("command", choices=("plan", "readback-plan", "run", "status", "pause", "resume", "recover",
                                             "overview", "publish-status"))
    args = parser.parse_args()
    bundle = args.bundle.resolve()
    require(bundle.parent == HERE, "bundle must remain inside integration")
    binding, _ = control(bundle/"binding.json")
    require(binding["execution_enabled"] is binding["efficacy_authorized"] is False, "integration is readback-only")
    state_dir = Path(binding["state_dir"])
    require(state_dir == bundle/"state", "canonical shared state directory required")
    if args.command == "publish-status":
        publish_status(bundle, binding)
        return 0
    if args.command == "overview":
        overview = checked(binding["outputs"]["scope_catalog"])
        status = state_dir/"status.json"
        overview["scheduler_status"] = control(status)[0] if status.is_file() else None
        print(json.dumps(overview, ensure_ascii=False, indent=2))
        return 0
    lane = "plan" if args.command == "plan" else "readback"
    config_ref = binding["outputs"][lane+"_config"]
    policy_ref = binding["outputs"][lane+"_policy"]
    config, policy = checked(config_ref), checked(policy_ref)
    require(policy["state_dir"] == str(state_dir), "unexpected state directory")
    if lane == "readback":
        require(all(not task["command"] and task["resume_policy"] == "reuse_only" for task in config["tasks"])
                and all(entry["role"] == "check" for entry in policy["entries"]),
                "production commands cannot enter the readback run")
    scheduler = checked(binding["upstream_controls"]["scheduler"])
    manifest = checked(scheduler["manifest"])
    from hashlib import sha256
    for ref in manifest["files"]:
        p = Path(ref["path"])
        if p.suffix != ".py":
            continue
        data = p.read_bytes()
        require(len(data) == ref["bytes"] and sha256(data).hexdigest() == ref["sha256"],
                f"scheduler code drift {p.name}")
    command = "plan" if args.command == "readback-plan" else args.command
    argv = [sys.executable, "-B", "-u", scheduler["entry"]["path"],
            "--config", config_ref["path"], "--policy", policy_ref["path"], command]
    return subprocess.run(argv, shell=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())

"""Assemble a full control plan and a small, strictly read-only adoption run."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
BASE = HERE.parent
CTL = BASE.parent / "中控/新中控接手_2026-12-01"
STAGE = "calculation_correctness_only"
HEADER = {"schema_version": 1, "stage": STAGE, "efficacy_authorized": False}
SOURCE_COUNTS = {"MONTH61": 61, "FISCAL162": 162, "PRICE265": 265, "OTHER39": 39}
SMOKE = {"archive_month61_10_2010", "fiscal162.reuse.201102",
         "technical-reuse-qualification", "technical-reuse-six-day"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def wire(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()


def control(path):
    path = Path(path)
    require(path.suffix == ".json" and not any("dependency_windows" in p for p in path.parts),
            f"control path {path}")
    with path.open("rb") as stream:
        data = stream.read(8*2**20 + 1)
    require(len(data) <= 8*2**20, f"oversize control {path}")
    return json.loads(data), {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def checked(ref):
    document, actual = control(ref["path"])
    require(actual == ref, f"control pin drift {ref['path']}")
    return document


def save(path, value):
    with path.open("xb") as stream:
        stream.write(wire(value))
    return control(path)[1]


def check_header(data):
    require(all(data.get(k) == v and type(data[k]) is type(v) for k, v in HEADER.items()), "stage/schema mismatch")


def registry(tasks, entries):
    selected = set()
    for task in tasks:
        for field, role in (("command", "compute"), ("check_command", "check")):
            argv = task[field]
            if not argv:
                require(role == "compute" and task["resume_policy"] == "reuse_only", task["id"])
                continue
            matches = [i for i, entry in enumerate(entries)
                       if entry["role"] == role and entry["cwd"] == task["cwd"]
                       and entry["argv_prefix"] == argv[:4] and len(entry["tail_regex"]) == len(argv[4:])
                       and all(re.fullmatch(pattern, arg) for pattern, arg in zip(entry["tail_regex"], argv[4:]))]
            require(len(matches) == 1, f"command registry match {task['id']} {role}: {matches}")
            selected.add(matches[0])
    return [entries[i] for i in sorted(selected)]


def validate_ownership(tasks, readback=False):
    seen = {}
    ids = {t["id"] for t in tasks}
    require(len(ids) == len(tasks), "duplicate task ID")
    for task in tasks:
        require(set(task["dependencies"]) <= ids, f"unknown dependency {task['id']}")
        if readback:
            require(not task["command"] and task["resume_policy"] == "reuse_only", "readback cannot compute")
        for output in task["outputs"]:
            path = Path(output)
            require(path.is_absolute() and path.resolve() == path and not any(
                "dependency_windows" in p for p in path.parts), output)
            require(not any(path.is_relative_to(p) or p.is_relative_to(path) for p in seen),
                    f"overlapping output {output}")
            if readback:
                require(path.exists(), f"readback output missing {path}")
            seen[path] = task["id"]


def family_catalog(inventory, tasks, technical, month, compact, links):
    work = inventory["work"]
    sources = {family: sorted(s["source_id"] for s in inventory["sources"] if s["family"] == family)
               for family in SOURCE_COUNTS}
    flat = [key for keys in sources.values() for key in keys]
    require({k: len(v) for k, v in sources.items()} == SOURCE_COUNTS and len(set(flat)) == 527, "527 source partition")
    skipped = inventory["skip6"]
    require(len(set(skipped)) == 6 and not set(skipped) & set(flat), "six skip partition")
    registered = {t["id"]: t for t in tasks}
    require(month["keys"] == 1004304 and month["complete_bucket_years"] == 32 and month["effects"] is False,
            "MONTH61 previously accepted wave")
    require(technical["scale"]["full_key_denominator"] == inventory["component_output_keys"]["PRICE265"],
            "technical formal component axis")
    require(compact["status"] == "PASS_ALL_8_COMPACT_SAMPLES_EXACT_CANONICAL_READBACK"
            and compact["keys"] == 7584 and compact["formula_calls"] == 0, "C140 independent compact readback")
    next_step = {
        "MONTH61": "Complete each exact remaining bucket-year's accepted-input and independent expectation bindings for the registered generic annual check. "
                   "Keep accepted historical batches and paused 12/13 owned outputs outside new computation.",
        "FISCAL162": "Review the compiled production adoption and its existing independent checker. "
                     "88 fresh scopes already have registered compute/check pairs; enable a bounded isolated sample only after adoption.",
        "PRICE265": "Bind the official daily qualification axis to an actual production adapter, recursive-state coverage and "
                    "independent annual comparisons. The accepted C140 eight-item codec scope covers only lossless storage.",
        "OTHER39": "Supply full per-lane history/cohort/market reference, preserve as-of boundaries, and register production plus "
                   "independent checks for each supported subfamily.",
    }
    families = {}
    for family in SOURCE_COUNTS:
        rows = [row for row in work if row["family"] == family]
        eligible = sorted(t["id"] for t in tasks if t["family"] == family)
        if family == "PRICE265":
            eligible = sorted(t["id"] for t in tasks if t["family"] in ("PRICE265", "PRICE265-QUAL", "PRICE188"))
        families[family] = {
            "sources": sources[family],
            "source_count": len(sources[family]),
            "component_count": inventory["component_counts"][family],
            "formal_source_endpoint_pairs": inventory["source_endpoint_pairs"][family],
            "formal_component_output_keys": inventory["component_output_keys"][family],
            "source_work_units": len(rows),
            "source_inventory_statuses": dict(Counter(row["status"] for row in rows)),
            "registered_fresh_candidates": [k for k in eligible if registered[k]["resume_policy"] != "reuse_only"],
            "registered_existing_readbacks": [k for k in eligible if registered[k]["resume_policy"] == "reuse_only"],
            "next_step": next_step[family],
        }
    families["MONTH61"]["prior_evidence"] = {
        "latest_complete_10_11_wave": {"keys": month["keys"], "bucket_years": month["complete_bucket_years"],
                                     "sample_cases": month["independent_samples"], "receipt": links["month_latest_full_wave"]},
        "legacy_12_13": "paused; five complete local annual outputs do not imply full wave acceptance",
        "generic_independent_check": inventory["month_independent_check"],
    }
    families["FISCAL162"]["prior_evidence"] = {
        "existing_periods": sorted(row["periods"][0] for row in work if row["family"] == "FISCAL162"
                                   and row["status"] != "registered_candidate"),
        "unregistered_existing_period_readbacks": sum(row["family"] == "FISCAL162"
            and row["status"] != "registered_candidate" and "registered_task" not in row for row in work),
    }
    families["PRICE265"]["prior_evidence"] = {
        "technical_scope_inventory": links["technical_inventory"], "daily_eligibility": technical["scale"],
        "C140_compact_sample": {"receipt": links["C140_controller_readback"], "keys": compact["keys"], "items": 8},
        "remaining": [item for item in technical["pending"] if item["id"] != "PRICE265-columnar-real-compare"],
    }
    families["OTHER39"]["supply_gaps"] = [
        {"lane": lane, "units": count, "reason": reason}
        for (lane, reason), count in sorted(Counter((row["lane"], row["reason"]) for row in work
                                                   if row["family"] == "OTHER39").items())
    ]
    return {"supported_definitions": 527, "catalog_definitions": 533, "skipped_definitions": skipped,
            "observation_years": [2010, 2025], "families": families, "source_work_index": links["D_inventory"],
            "scope_control": inventory["controls"]["scope"], "execution_enabled": False, "stage": STAGE,
            "status": "STATIC_SCOPE_AND_EXECUTION_GAPS", "efficacy_authorized": False}


def build(out):
    require(out.parent == HERE and not out.exists(), "fresh integration output")
    release, d_ready_ref = control(BASE/"adapters/READY.json")
    require(release["status"] == "READY_FOR_INTEGRATION_REVIEW_CALCULATION_ONLY"
            and release["execution_enabled"] is release["efficacy_authorized"] is False, "D ready required")
    preview = BASE/"adapters"/release["preview"]
    require(preview.parent == BASE/"adapters" and re.fullmatch(r"preview_v[1-9][0-9]*", preview.name), "D preview root")
    refs = {key:release[key] for key in ("tasks", "policy", "inventory", "adoption")}
    require(all(Path(ref["path"]).parent == preview for ref in refs.values()), "D READY scope mismatch")
    d_config, d_policy, inventory, adoption = [checked(refs[k]) for k in ("tasks", "policy", "inventory", "adoption")]
    tech, c_ref = control(BASE/"technical_adapter/scheduler_fragment.json")
    c_inventory, c_inv_ref = control(BASE/"technical_adapter/inventory.json")
    b_config, b_ref = control(BASE/"validation/archive_scheduler_config.json")
    b_policy, b_pol_ref = control(BASE/"validation/archive_scheduler_policy_v2.json")
    contract, contract_ref = control(BASE/"IMPLEMENTATION_CONTRACT.json")
    pause, pause_ref = control(BASE/"PAUSED_PRODUCTION_BOUNDARY.json")
    month, month_ref = control(CTL/"A116_B140月度61桶10与11完整波中控限定验收_v1.json")
    compact, compact_ref = control(BASE/"controller_checks/c140_actual_readback.json")
    scheduler, scheduler_ref = control(BASE/"scheduler_v2/SCHEDULER_READY.json")
    for document in (d_config, d_policy, inventory, adoption, tech, b_config, b_policy):
        check_header(document)
    require(adoption["execution_enabled"] is False and contract["revision"] == 2
            and contract["efficacy_authorized"] is False and pause["all_observed_live_stopped"] is True,
            "only disabled candidate and paused legacy state may be assembled")
    links = {"D_ready": d_ready_ref, "D_config": refs["tasks"], "D_policy": refs["policy"],
             "D_inventory": refs["inventory"], "D_adoption": refs["adoption"],
             "C_fragment": c_ref, "technical_inventory": c_inv_ref, "B_archive_config": b_ref,
             "B_archive_policy": b_pol_ref, "contract": contract_ref, "paused_production": pause_ref,
             "month_latest_full_wave": month_ref, "C140_controller_readback": compact_ref, "scheduler": scheduler_ref}
    b_task, = b_config["tasks"]
    match = next(t for t in d_config["tasks"] if t["id"] == b_task["id"])
    require(match["family"] == b_task["family"] == "MONTH61" and
            match["check_command"][:6] == b_task["check_command"][:6]
            and match["resume_policy"] == b_task["resume_policy"] == "reuse_only",
            "archived MONTH61 aliases must select identical source scope")
    prior = Path(b_task["check_command"][-1]) / "verification.json"
    prior_data, prior_ref = control(prior)
    require(prior_data["status"] == "passed" and prior_data["task_id"] == b_task["id"]
            and prior_data["task_identity"] == b_task["check_command"][-2], "B must take its existing readback branch")
    links["B_existing_sidecar"] = prior_ref
    limits = d_config["resource_limits"]
    require(1 <= limits["production_slots"] <= 2 and limits["comparison_slots"] == 1
            and limits["min_free_disk_bytes"] == 8*2**30, "global resource budget changed")
    classes = dict(limits["classes"])
    for name, resource in tech["resource_classes"].items():
        require(name not in classes or classes[name] == resource, f"resource class clash {name}")
        classes[name] = resource
    classes["month_archive_check"] = b_config["resource_limits"]["classes"][b_task["resource_class"]]
    qualified_b_task = b_task | {"resource_class": "month_archive_check", "check_resource_class": "month_archive_check"}
    by_id = {t["id"]: t for t in d_config["tasks"]}
    require(len(by_id) == len(d_config["tasks"]), "duplicate D task ID")
    by_id[b_task["id"]] = qualified_b_task
    for task in tech["tasks"]:
        require(task["id"] not in by_id or by_id[task["id"]] == task, f"D/C task mismatch {task['id']}")
        by_id[task["id"]] = task
    tasks = list(by_id.values())
    validate_ownership(tasks)
    entries = list({wire(entry):entry for entry in d_policy["entries"] + tech["policy_entries"] + b_policy["entries"]}.values())
    roots = sorted(set(d_policy.get("reuse_roots", []) + tech["reuse_roots"] + b_policy["reuse_roots"]))
    state_dir = out/"state"
    scope_control = inventory["controls"]["scope"]
    _, actual_scope_ref = control(scope_control["path"])
    require(scope_control == actual_scope_ref, "formal scope version")
    scope = {"source_definitions": 527, "skip_definitions": 6, "observation_years": [2010, 2025],
             "formal_scope_sha256": scope_control["sha256"]}
    plan = HEADER | {"resource_limits": limits | {"classes": classes}, "scope": scope, "tasks": tasks}
    policy = HEADER | {"state_dir": str(state_dir), "output_roots": sorted(set(d_policy["output_roots"])),
                       "reuse_roots": roots, "entries": registry(tasks, entries)}
    smoke = [t for t in tasks if t["id"] in SMOKE]
    require({t["id"] for t in smoke} == SMOKE, "smoke set")
    validate_ownership(smoke, readback=True)
    smoke_policy = policy | {"output_roots": [], "entries": registry(smoke, entries)}
    require(all(e["role"] == "check" for e in smoke_policy["entries"]), "only check entries in readback policy")
    catalog = family_catalog(inventory, tasks, c_inventory, month, compact, links)
    out.mkdir()
    own = {
        "plan_config": save(out/"full_config.json", plan),
        "plan_policy": save(out/"full_policy.json", policy),
        "readback_config": save(out/"readback_config.json", plan | {"tasks": smoke}),
        "readback_policy": save(out/"readback_policy.json", smoke_policy),
        "scope_catalog": save(out/"scope_catalog.json", catalog),
    }
    record = {"schema_version": 1, "stage": STAGE, "efficacy_authorized": False, "execution_enabled": False,
              "full_plan_tasks": len(tasks), "fresh_candidates_enabled": 0,
              "fresh_candidates_registered": sum(t["resume_policy"] != "reuse_only" for t in tasks),
              "registered_readbacks": sum(t["resume_policy"] == "reuse_only" for t in tasks),
              "selected_readback_subset": sorted(SMOKE), "state_dir": str(state_dir),
              "outputs": own, "upstream_controls": links,
              "deduplication": {"id": b_task["id"], "selected": b_ref,
                                "unused_alias_planned_destination": match["outputs"],
                                "identical_C_tasks_deduplicated":len(tech["tasks"])}}
    print(json.dumps(save(out/"binding.json", record), ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    build(args.out.resolve())

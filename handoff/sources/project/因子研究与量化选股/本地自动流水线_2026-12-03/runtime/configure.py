"""Build deterministic fiscal scheduler bindings from the frozen D adapter registry."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
BASE = HERE.parent
ADAPTERS = BASE/"adapters"
PRODUCTION_CONFIG = ADAPTERS/"production_runtime_v1"
RUNS = ADAPTERS/"runs"
PILOT = "fiscal162.201104.201105"
HEADER = {"schema_version":1, "stage":"calculation_correctness_only", "efficacy_authorized":False}
MAX_CONTROL = 8*2**20


def require(ok, reason):
    if not ok:
        raise ValueError(str(reason))


def control_bytes(path):
    path = Path(path)
    require(path.is_absolute() and path.resolve() == path and path.suffix in {".json", ".py", ".md"}
            and not any("dependency_windows" in p for p in path.parts), f"CONTROL_PATH {path}")
    with path.open("rb") as f:
        data = f.read(MAX_CONTROL+1)
    require(len(data) <= MAX_CONTROL, f"CONTROL_CAP {path}")
    return data, {"path":str(path), "bytes":len(data), "sha256":sha256(data).hexdigest()}


def document(path):
    data, ref = control_bytes(path)
    return json.loads(data), ref


def checked(ref):
    data, actual = control_bytes(ref["path"])
    require(actual == ref, f"PIN_DRIFT {ref['path']}")
    return json.loads(data)


def header(data):
    require(all(type(data.get(k)) is type(value) and data[k] == value for k,value in HEADER.items()), "STAGE_OR_SCHEMA")


def write(path, data):
    raw = (json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    if path.exists():
        require(control_bytes(path)[0] == raw, f"EXISTING_CONTROL_BYTES_DIFFER {path}")
    else:
        with path.open("xb") as f:
            f.write(raw)
    return control_bytes(path)[1]


def new_adoption(parent, scopes, enabled):
    dates = [scope.split(".")[1:] for scope in scopes]
    require(all(pair in parent["fiscal_pairs"] for pair in dates), "FISCAL_SCOPE_OUTSIDE_FROZEN_ADAPTER")
    result = parent | {"execution_enabled":enabled, "fiscal_pairs":dates}
    require(all(result[key] == value for key,value in parent.items()
                if key not in {"execution_enabled","fiscal_pairs"}), "UNINTENDED_ADOPTION_CHANGE")
    return result


def bind_task(task, old_ref, new_ref, templates):
    scope = task["id"]
    final_out = str(RUNS/scope)
    require(task["outputs"] == [final_out] and task["family"] == "FISCAL162"
            and task["resume_policy"] == "fresh_only" and task["resource_class"] == "fiscal"
            and task["max_attempts"] == 1, f"EXACT_FISCAL_CONTRACT {scope}")
    require(task["command"][4:] == ["compute",scope,old_ref["path"],old_ref["sha256"],final_out]
            and task["check_command"][4:] == [scope,old_ref["path"],old_ref["sha256"]],
            f"FROZEN_ARGV {scope}")
    command = [*task["command"][:6],new_ref["path"],new_ref["sha256"],final_out]
    check = [*task["check_command"][:5],new_ref["path"],new_ref["sha256"]]
    inputs = [new_ref if ref["path"] == old_ref["path"] else ref for ref in task["inputs"]]
    task_ref = task | {"command":command, "check_command":check, "inputs":inputs}
    policy = []
    for role,argv in (("compute", command), ("check", check)):
        options = [row for row in templates if row["role"] == role and row["argv_prefix"] == argv[:4]
                   and row["cwd"] == task["cwd"]]
        require(len(options) == 1, f"AMBIGUOUS_ADAPTER_ENTRY {scope}:{role}")
        entry, = options
        pins = [new_ref if pin["path"] == old_ref["path"] else pin for pin in entry["pins"]]
        require(any(pin["path"] == new_ref["path"] and pin["sha256"] == new_ref["sha256"] for pin in pins),
                f"ADOPTION_NOT_PINNED {scope}:{role}")
        updated = entry | {"tail_regex":[re.escape(arg) for arg in argv[4:]], "pins":pins}
        if role == "compute":
            updated["output_args"] = [4]
        policy.append(updated)
    return task_ref, policy


def build(bundle, selection=None):
    require(bundle.parent == HERE and re.fullmatch(r"bundle_v[1-9][0-9]*", bundle.name)
            and not bundle.exists(), "FRESH_RUNTIME_BUNDLE")
    d, dref = document(ADAPTERS/"READY.json")
    require(d["status"] == "READY_FOR_INTEGRATION_REVIEW_CALCULATION_ONLY" and d["execution_enabled"] is False
            and d["efficacy_authorized"] is False, "FROZEN_D_READY_REQUIRED")
    old_ref = d["adoption"]
    require(Path(old_ref["path"]).parent == ADAPTERS/d["preview"], "D_PREVIEW_SUBDIRECTORY")
    old = checked(old_ref)
    base_tasks = checked(d["tasks"])
    base_registry = checked(d["policy"])
    inventory = checked(d["inventory"])
    for value in (old,base_tasks,base_registry,inventory):
        header(value)
    require(not old["execution_enabled"] and len(inventory["sources"]) == 527 and len(inventory["work"]) == 1928
            and sum(inventory["component_counts"].values()) == 578, "FORMAL_SCOPE_DRIFT")
    candidates = {t["id"]:t for t in base_tasks["tasks"] if t["family"] == "FISCAL162"
                  and t["resume_policy"] == "fresh_only"}
    expected = ["fiscal162."+".".join(pair) for pair in old["fiscal_pairs"]]
    require(len(candidates) == len(expected) == len(set(expected)) == 88 and set(candidates) == set(expected)
            and expected[0] == PILOT, "FROZEN_FISCAL_88_AXIS")
    selection_data = HEADER | {"selected_scopes":expected, "queue_execution_enabled":False}
    selection_ref = None
    if selection is not None:
        selection_data, selection_ref = document(selection)
        header(selection_data)
        require(set(selection_data) == set(HEADER)|{"selected_scopes","queue_execution_enabled"}, "QUEUE_SELECTION_SCHEMA")
    scopes = selection_data["selected_scopes"]
    queue_enabled = selection_data["queue_execution_enabled"]
    require(isinstance(scopes,list) and type(queue_enabled) is bool and bool(scopes) and
            all(type(scope) is str and scope in candidates for scope in scopes)
            and scopes == sorted(set(scopes)) and scopes[0] == PILOT, "QUEUE_SELECTION_SCOPE")

    scheduler, scheduler_ref = document(BASE/"scheduler_v2/SCHEDULER_READY.json")
    controller, controller_ref = document(BASE/"controller_checks/scheduler_v2_root.json")
    require(controller["native_exit"] == 0 and controller["manifest_sha256"] == scheduler["manifest"]["sha256"],
            "SCHEDULER_ROOT_VERIFICATION")
    integration, integration_ref = document(BASE/"integration/INTEGRATION_READY.json")
    linked = checked(integration["binding"])
    board = linked["outputs"]["scope_catalog"]
    board_data = checked(board)
    coverage = checked(integration["progress_status"])["full_scope_inventory"]
    require((coverage["supported_definitions"],coverage["formal_components"],coverage["formal_work_units"],
             coverage["registered_tasks"]) == (527,578,1928,94) and board_data["source_work_index"] == d["inventory"],
            "D_AND_INTEGRATION_SCOPE_IDENTITY")
    c_manifest, c_ref = document(BASE/"presentation/delivery_manifest.json")
    renderer = c_manifest["members"]["serve.py"]
    require(control_bytes(renderer["path"])[1] == renderer, "FROZEN_PRESENTATION")
    pilot_preflight, preflight_ref = document(ADAPTERS/d["preview"]/f"preflight_{PILOT}.json")
    require((pilot_preflight["periods"],pilot_preflight["keys"],pilot_preflight["prepared_bytes"],
             pilot_preflight["numeric_body_opens"],pilot_preflight["effects"])
            == (["201104","201105"],793962,350760923,0,False), "FROZEN_PILOT_SCOPE")
    for pin in set((r["path"],r["sha256"]) for r in pilot_preflight["ready"].values()):
        ready, ready_ref = document(pin[0])
        require(ready_ref["sha256"] == pin[1]
                and all(ready["months"][m]["keys"] == 2916 for m in pilot_preflight["periods"]),
                "PILOT_INDEPENDENT_EXPECTATION_SCOPE")
    _, daily_scope = document(inventory["controls"]["scope"]["path"])
    require(daily_scope == inventory["controls"]["scope"], "FORMAL_SCOPE_PIN_CHANGED")
    state_dir = HERE/"state"
    limits = base_tasks["resource_limits"]
    require(limits["classes"]["fiscal"] == {"lane":"production","rss_bytes":4*2**30,"threads":2,
                                            "output_bytes":256*2**20}
            and limits["classes"]["comparison"] == {"lane":"comparison","rss_bytes":2*2**30,"threads":2,
                                                    "output_bytes":16*2**20}
            and (limits["production_slots"],limits["comparison_slots"],limits["memory_budget_bytes"],
                 limits["min_free_disk_bytes"]) == (1,1,9*2**30,8*2**30), "RESOURCE_CONTRACT_CHANGED")
    common = HEADER | {"resource_limits":limits,"scope":{"definitions":527,"components":578,"formal_years":[2010,2025],
        "formal_scope_sha256":daily_scope["sha256"],"adapter_ready_sha256":dref["sha256"]}}
    require(PRODUCTION_CONFIG.is_dir() and PRODUCTION_CONFIG.resolve() == PRODUCTION_CONFIG,
            "ADAPTER_CONFIG_DIRECTORY")
    pilot_policy = write(PRODUCTION_CONFIG/"pilot_adoption_v1.json",new_adoption(old,[PILOT],True))
    queue_policy = write(PRODUCTION_CONFIG/f"queue_adoption_{bundle.name}.json",new_adoption(old,scopes[1:],queue_enabled))
    pilot, pilot_entries = bind_task(candidates[PILOT],old_ref,pilot_policy,base_registry["entries"])
    queued = [bind_task(candidates[scope],old_ref,queue_policy,base_registry["entries"]) for scope in scopes[1:]]
    registry_base = HEADER | {"state_dir":str(state_dir),"output_roots":[str(RUNS)],"reuse_roots":[]}
    bundle.mkdir()
    pilot_cfg = write(bundle/"pilot_config.json",common | {"tasks":[pilot]})
    pilot_registry = write(bundle/"pilot_registry.json",registry_base | {"entries":pilot_entries})
    queue_cfg = write(bundle/"queue_config.json",common | {"tasks":[pilot,*(task for task,_ in queued)]})
    queue_registry = write(bundle/"queue_registry.json",registry_base | {
        "entries":pilot_entries+[entry for _,entries in queued for entry in entries]})
    original_controls = {"D_READY":dref, "D_frozen_adoption":old_ref, "D_frozen_inventory":d["inventory"],
        "scheduler_ready":scheduler_ref, "scheduler_controller":controller_ref, "integration":integration_ref,
        "scope_catalog":board, "integration_progress":integration["progress_status"],
        "renderer":renderer, "pilot_frozen_preflight":preflight_ref,"selection":selection_ref}
    profiles = {"pilot":{"config":pilot_cfg,"registry":pilot_registry,"adoption":pilot_policy,
                          "execution_enabled":True,"tasks":1},
                "queue":{"config":queue_cfg,"registry":queue_registry,"adoption":queue_policy,
                         "execution_enabled":queue_enabled,"tasks":len(scopes)}}
    data = HEADER | {"status":"CONTROL_CONFIG_BUILT_NO_CALCULATION","state_dir":str(state_dir),
        "profiles":profiles,"upstream":original_controls,"registered_fiscal_scopes":expected,
        "pilot":{"id":PILOT,"output":pilot["outputs"][0],"independent_ready":pilot_preflight["ready"],
            "prepared_objects":709,"prepared_bytes":350760923,"expected_keys":793962,"independent_sample_keys":5832},
        "selected_scope_count":len(scopes),"real_computation_started":False}
    print(json.dumps(write(bundle/"binding.json",data),ensure_ascii=False))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out",type=Path,default=HERE/"bundle_v1")
    p.add_argument("--selection",type=Path)
    args = p.parse_args()
    build(args.out.resolve(),args.selection.resolve() if args.selection else None)

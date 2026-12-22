"""Validate local configuration and the separately maintained command registry."""

from hashlib import sha256
import json
from pathlib import Path
import re


STAGE = "calculation_correctness_only"
MIB = 2**20
GIB = 2**30
NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}")
SHA = re.compile(r"[0-9a-f]{64}")
BODY = {".parquet", ".csv", ".arrow", ".zip", ".gz", ".zst", ".npz", ".pkl", ".pickle"}


class ContractError(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise ContractError(str(reason))


def encoded(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                       allow_nan=False) + "\n").encode()


def digest(value):
    return sha256(encoded(value)).hexdigest()


def path_of(text, *, resolve=True):
    require(isinstance(text, str), "PATH_TYPE")
    path = Path(text)
    require(path.is_absolute() and str(path) == text and ".." not in path.parts, f"NONCANONICAL_PATH {text}")
    if resolve:
        require(path.resolve() == path, f"NONCANONICAL_PATH {path}")
    require(not any("dependency_windows" in part for part in path.parts), "PROHIBITED_DEPENDENCY")
    return path


def bounded(path, limit=8*MIB):
    path_of(str(path), resolve=False)
    require(path.is_file(), f"MISSING_CONTROL {path}")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    require(len(data) <= limit, f"CONTROL_SIZE {path}")
    return data


def control(path, limit=8*MIB):
    require(path.suffix == ".json", f"CONTROL_JSON_REQUIRED {path}")
    return json.loads(bounded(path, limit))


def declared_pin(ref):
    require(isinstance(ref, dict) and "path" in ref and "sha256" in ref, "PIN_FIELDS")
    path = path_of(ref["path"], resolve=False)
    require(isinstance(ref["sha256"], str) and SHA.fullmatch(ref["sha256"]), f"PIN_SHA256 {path}")
    return path


def check_pin(ref, *, executable=False, limit=8*MIB):
    path = declared_pin(ref)
    require(executable or path.suffix not in BODY, f"BODY_NOT_CONTROL {path}")
    if not executable:
        path_of(str(path))
    data = bounded(path, limit)
    require(sha256(data).hexdigest() == ref["sha256"], f"PIN_DRIFT {path}")
    if "bytes" in ref:
        require(len(data) == ref["bytes"], f"PIN_SIZE_DRIFT {path}")
    return path


def overlaps(first, second):
    return first.is_relative_to(second) or second.is_relative_to(first)


def number(value, low, high, label):
    require(type(value) is int and low <= value <= high, label)
    return value


def header(document):
    require(type(document.get("schema_version")) is int and document["schema_version"] == 1
            and document.get("stage") == STAGE and document.get("efficacy_authorized") is False, "STAGE_OR_SCHEMA")


def compile_policy(raw):
    header(raw)
    state = path_of(raw["state_dir"])
    writable = [path_of(p) for p in raw["output_roots"]]
    reusable = [path_of(p) for p in raw.get("reuse_roots", [])] + writable
    require(bool(reusable), "NO_OUTPUT_ROOT")
    require(all(not overlaps(state, root) for root in reusable), "STATE_OUTPUT_OVERLAP")
    require(isinstance(raw["entries"], list) and bool(raw["entries"]), "EMPTY_COMMAND_REGISTRY")
    entries = {}
    verified = set()
    for entry in raw["entries"]:
        prefix = entry["argv_prefix"]
        require(isinstance(prefix, list) and len(prefix) == 4 and prefix[1:3] == ["-B", "-u"], "REGISTERED_PYTHON_FORM")
        executable, program = path_of(prefix[0], resolve=False), path_of(prefix[3])
        require(re.fullmatch(r"python(?:[0-9]+(?:\.[0-9]+)*)?", executable.name)
                and program.suffix == ".py", "REGISTERED_PYTHON_ENTRY")
        require(entry["role"] in {"compute", "check"} and type(entry["checkpoint_safe"]) is bool, "REGISTERED_ROLE")
        require(path_of(entry["cwd"]).is_dir(), "REGISTERED_CWD")
        pin_paths = {declared_pin(pin) for pin in entry["pins"]}
        require(len(pin_paths) == len(entry["pins"]) and {executable, program} <= pin_paths, "ENTRY_NOT_PINNED")
        require(entry["output_schema"] == ("validator_receipt_v1" if entry["role"] == "check" else "declared_outputs_v1"),
                "REGISTERED_OUTPUT_SCHEMA")
        for key in ("rss_bytes", "threads", "output_bytes", "timeout_seconds"):
            number(entry["limits"][key], 1, 2**50, f"REGISTERED_LIMIT_{key}")
        for pin in entry["pins"]:
            key = (pin["path"], pin["sha256"], pin.get("bytes"))
            if key not in verified:
                check_pin(pin, executable=Path(pin["path"]) == executable, limit=64*MIB)
                verified.add(key)
        require(isinstance(entry["tail_regex"], list)
                and all(isinstance(x, str) and len(x) <= 512 for x in entry["tail_regex"]), "REGISTERED_ARGV_SCHEMA")
        patterns = tuple(re.compile(x) for x in entry["tail_regex"])
        index = (entry["role"], tuple(prefix))
        entries.setdefault(index, []).append((entry, patterns))
    return state, writable, reusable, entries


def match_entry(entries, role, argv, cwd, resource, timeout):
    require(isinstance(argv, list) and all(isinstance(x, str) and "\0" not in x and len(x) <= 4096 for x in argv),
            "INVALID_ARGV")
    options = entries.get((role, tuple(argv[:4])), [])
    matches = [entry for entry, patterns in options if cwd == entry["cwd"] and len(argv[4:]) == len(patterns)
               and all(p.fullmatch(s) for p, s in zip(patterns, argv[4:]))]
    require(len(matches) == 1, f"UNREGISTERED_OR_AMBIGUOUS_{role.upper()}_ARGV")
    entry, = matches
    desired = {k: resource[k] for k in ("rss_bytes", "threads", "output_bytes")} | {"timeout_seconds": timeout}
    require(all(v <= entry["limits"][k] for k, v in desired.items()), f"ENTRY_RESOURCE_EXCEEDED {role}")
    return entry


def load_plan(config_path, policy_path, *, verify_inputs=False):
    config_bytes, policy_bytes = bounded(config_path), bounded(policy_path)
    require(config_path.suffix == policy_path.suffix == ".json", "CONTROL_JSON_REQUIRED")
    config, policy = json.loads(config_bytes), json.loads(policy_bytes)
    header(config)
    state, writable, reusable, entries = compile_policy(policy)
    resource = config["resource_limits"]
    number(resource["production_slots"], 1, 2, "PRODUCTION_SLOT_CAP")
    number(resource["comparison_slots"], 1, 1, "COMPARISON_SLOT_CAP")
    number(resource["min_free_disk_bytes"], 8*GIB, 2**55, "DISK_RESERVE_FLOOR")
    number(resource["memory_budget_bytes"], 1, 2**55, "MEMORY_BUDGET")
    number(resource.get("log_bytes", MIB), 1024, 16*MIB, "LOG_CAP")
    classes = resource["classes"]
    for key, item in classes.items():
        require(NAME.fullmatch(key) and item["lane"] in {"production", "comparison"}, "RESOURCE_CLASS")
        number(item["threads"], 1, 128, "THREAD_CAP")
        number(item["rss_bytes"], 1, resource["memory_budget_bytes"], "MEMORY_CLASS_CAP")
        number(item["output_bytes"], 1, 2**40, "OUTPUT_CLASS_CAP")
    rows = {}
    output_claims = []
    require(isinstance(config["tasks"], list) and bool(config["tasks"]), "EMPTY_TASKS")
    for task in config["tasks"]:
        task_id, family = task["id"], task["family"]
        require(NAME.fullmatch(task_id) and NAME.fullmatch(family) and task_id not in rows, "TASK_ID")
        require(isinstance(task["dependencies"], list) and len(set(task["dependencies"])) == len(task["dependencies"]),
                f"DUPLICATE_DEPENDENCY {task_id}")
        mode = task["resume_policy"]
        require(mode in {"fresh_only", "checkpoint", "reuse_only"}, f"RESUME_POLICY {task_id}")
        timeout = number(task["timeout_seconds"], 1, 86400, "TIMEOUT")
        number(task["max_attempts"], 1, 5, "ATTEMPT_CAP")
        cwd = path_of(task["cwd"])
        require(cwd.is_dir(), f"TASK_CWD {cwd}")
        compute_resource = classes[task["resource_class"]]
        check_resource = classes[task.get("check_resource_class", "comparison")]
        require(check_resource["lane"] == "comparison", "CHECK_REQUIRES_COMPARISON_LANE")
        check = match_entry(entries, "check", task["check_command"], str(cwd), check_resource, timeout)
        compute = None
        if mode == "reuse_only":
            require(task["command"] == [], "REUSE_ONLY_CANNOT_COMPUTE")
        else:
            compute = match_entry(entries, "compute", task["command"], str(cwd), compute_resource, timeout)
            require(mode != "checkpoint" or compute["checkpoint_safe"], "UNREGISTERED_CHECKPOINT_RESUME")
        require(isinstance(task["inputs"], list), "INPUT_PINS")
        input_paths = [declared_pin(pin) for pin in task["inputs"]]
        require(len(input_paths) == len(set(input_paths)), "DUPLICATE_INPUT_PIN")
        if verify_inputs:
            for pin in task["inputs"]:
                check_pin(pin)
        require(isinstance(task["outputs"], list) and bool(task["outputs"]), "EMPTY_OUTPUTS")
        for name in task["outputs"]:
            path = path_of(name)
            roots = reusable if mode == "reuse_only" else writable
            require(any(path != r and path.is_relative_to(r) for r in roots), f"OUTPUT_OUTSIDE_REGISTERED_ROOT {path}")
            require(not any(overlaps(path, p) for p in input_paths), f"SELF_INPUT_OUTPUT_OVERLAP {path}")
            output_claims.append((str(path), task_id))
        if compute is not None:
            tail = task["command"][4:]
            output_args = compute.get("output_args")
            if output_args is not None:
                require(isinstance(output_args, list) and len(output_args) == len(task["outputs"])
                        and all(type(i) is int and 0 <= i < len(tail) for i in output_args)
                        and [tail[i] for i in output_args] == task["outputs"], f"COMMAND_OUTPUT_BINDING {task_id}")
            else:
                require(all(tail.count(output) == 1 for output in task["outputs"]), f"COMMAND_OUTPUT_BINDING {task_id}")
        rows[task_id] = {"task": task, "compute": compute, "check": check, "work_resource": compute_resource,
                         "check_resource": check_resource}
    owners = {}
    for name, task_id in sorted(output_claims):
        path = Path(name)
        require(path not in owners and not any(parent in owners for parent in path.parents),
                f"OUTPUT_OWNERSHIP_OVERLAP {task_id} {path}")
        owners[path] = task_id
    remaining = set(rows)
    ordered = {}
    for node in rows.values():
        require(set(node["task"]["dependencies"]) <= remaining, "UNKNOWN_DEPENDENCY")
    while remaining:
        ready = sorted(task_id for task_id in remaining if set(rows[task_id]["task"]["dependencies"]) <= ordered.keys())
        require(ready, "DEPENDENCY_CYCLE")
        for task_id in ready:
            node = rows[task_id]
            deps = {key: ordered[key]["identity"] for key in node["task"]["dependencies"]}
            identity = digest({"spec": node, "scope": config.get("scope", {}), "dependencies": deps, "stage": STAGE})
            ordered[task_id] = node | {"identity": identity}
        remaining.difference_update(ready)
    versions = {"config_sha256": sha256(config_bytes).hexdigest(), "policy_sha256": sha256(policy_bytes).hexdigest(),
                "scope_sha256": digest(config.get("scope", {}))}
    return state, resource, ordered, versions

# synthetic stage corruption

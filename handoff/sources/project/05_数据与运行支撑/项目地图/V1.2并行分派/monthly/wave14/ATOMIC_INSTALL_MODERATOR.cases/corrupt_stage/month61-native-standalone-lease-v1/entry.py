"""Inspect the installed package or the two bound real control plans without execution."""
import argparse
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys

VERSION = "month61-native-standalone-lease-v1"
CORE = ("contracts", "pipeline", "processes", "state")
SUPERVISOR = "tech265_capacity_native_run_v1/run_once.py"
APP_NAME = "month61_w14_native_standalone_lease_v1"
CONTROLS = "CONTROL_BINDINGS.json"
MANIFEST = "MANIFEST.json"
STAMP = "INSTALLATION.json"
MEMBERS = {"entry.py", CONTROLS, SUPERVISOR, *(f"scheduler_v2/{name}.py" for name in CORE)}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def encoded(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def signed_file(path):
    require(path.is_absolute() and path.resolve() == path and path.is_file(), f"UNBOUND_FILE {path}")
    raw = path.read_bytes()
    return raw, {"path": str(path), "sha256": sha256(raw).hexdigest(), "bytes": len(raw)}


def verified(reference):
    actual, signature = signed_file(Path(reference["path"]))
    require(signature == reference, "CONTROL_OR_CODE_PIN_CHANGED " + reference["path"])
    return actual


def path_signature(root, entry, manifest_sha):
    return sha256(encoded({"root": str(root), "entry": str(entry), "manifest_sha256": manifest_sha})).hexdigest()


def check_tree(root, manifest_sha, expected_path=None):
    require(root.is_absolute() and root.resolve() == root and root.name == VERSION, "NONCANONICAL_VERSION_PATH")
    raw, pin = signed_file(root / MANIFEST)
    require(pin["sha256"] == manifest_sha, "MANIFEST_SHA256_MISMATCH")
    manifest = json.loads(raw)
    require(manifest["version"] == VERSION and set(manifest["files"]) == MEMBERS, "WRONG_PACKAGE_LAYOUT")
    expect = MEMBERS | {MANIFEST, STAMP, "scheduler_v2", "tech265_capacity_native_run_v1"}
    actual = set()
    for path in root.rglob("*"):
        require(not path.is_symlink(), "INSTALLED_SYMLINK")
        actual.add(str(path.relative_to(root)))
    require(actual == expect, "UNEXPECTED_OR_MISSING_INSTALLED_PATH")
    for name, item in manifest["files"].items():
        _, f = signed_file(root / name)
        require((f["sha256"], f["bytes"]) == (item["sha256"], item["bytes"]), "INSTALLED_FILE_DIGEST_CHANGED " + name)
    stamp = json.loads(signed_file(root / STAMP)[0])
    value = path_signature(root, root / "entry.py", manifest_sha)
    require(stamp == {"version": VERSION, "entry_path": str(root / "entry.py"), "root_path": str(root),
                      "path_binding_sha256": value, "manifest_sha256": manifest_sha}, "INSTALLATION_BINDING_MISMATCH")
    require(expected_path is None or expected_path == value, "PATH_BINDING_SHA256_MISMATCH")
    return stamp


def load_supervisor(manifest_sha, path_sha):
    """Load one pinned runtime in a fresh isolated interpreter for a future scoped launcher."""
    root = Path(__file__).resolve().parent
    check_tree(root, manifest_sha, path_sha)
    require(sys.flags.isolated and sys.flags.dont_write_bytecode, "USE_ISOLATED_PYTHON_I_B")
    loaded = set(CORE + (APP_NAME,)) & sys.modules.keys()
    require(not loaded, "RUNTIME_MODULE_ALREADY_LOADED " + ",".join(sorted(loaded)))
    source = root / SUPERVISOR
    spec = importlib.util.spec_from_file_location(APP_NAME, source)
    native = importlib.util.module_from_spec(spec)
    try:
        sys.modules[APP_NAME] = native
        spec.loader.exec_module(native)
        require(all(Path(sys.modules[name].__file__).resolve() == root / f"scheduler_v2/{name}.py"
                    for name in CORE), "LOADED_RUNTIME_ORIGIN_MISMATCH")
    except BaseException:
        sys.modules.pop(APP_NAME, None)
        raise
    return native


def monthly_control(binds):
    item = binds["monthly"]
    record = json.loads(verified(item["wave10_result"]))
    raw = json.loads(verified(item["node"]))
    verified(item["selection"])
    verified(item["recovery"])
    verified(item["adapter"])
    verified(item["original_code_release"])
    for pin in item["original_code_pins"]:
        verified(pin)
    require(verified(item["preflight_exit"]).strip() == b"0", "ORIGINAL_PREFLIGHT_NONZERO")
    binding = raw["isolated_binding"]
    task = raw["task"]
    require(record["scope"] == task["id"] == "month61.33.2012" and
            sha256(encoded(binding)).hexdigest() == raw["identity"] == item["identity"], "MONTHLY_CONTROL_IDENTITY_CHANGED")
    require(record["exact_isolated_node"] == item["node"] and record["ready_only_preflight"] == item["selection"]
            and record["year_readset"] == binding["year_readset"] == item["year_readset"]
            and binding["frozen_code_release"] == item["original_code_release"]
            and raw["isolated_binding"]["adapter"] == item["adapter"], "MONTHLY_PREPARATION_REFERENCES_CHANGED")
    require(record["commands"]["once_predecessors_have_passed"] == item["legacy_command"]
            and record["isolated_entry"] == item["adapter"]
            and all(argv[3:] == [item["adapter"]["path"], task["cwd"], name, task["id"]]
                    for name, argv in (("compute", task["command"]), ("check", task["check_command"]))),
            "MONTHLY_START_ENTRY_CHANGED")
    state = Path(task["cwd"]) / "native_state"
    directory = Path(task["outputs"][0])
    fresh = not (state.exists() or directory.exists())
    snapshot = {"scope": task["id"], "identity": raw["identity"], "legacy_fallback": item["legacy_command"],
                "prepared_compute_entry": task["command"], "prepared_check_entry": task["check_command"],
                "expected_state_path": str(state), "expected_output_path": str(directory),
                "prepared_state_exists": state.exists(), "prepared_output_exists": directory.exists(),
                "year_readset_body_opened":False, "production_start_authorized_by_this_readback":False}
    return (0 if fresh else 75), snapshot | {
        "status": "PREFLIGHT_REFERENCES_MATCH" if fresh else "EXISTING_NATIVE_STATE_REQUIRES_OWNER_READBACK"}


def daily_control(binds):
    item = binds["daily"]
    registration = json.loads(verified(item["registration"]))
    control = json.loads(verified(item["dry_run_log"]))
    status = json.loads(verified(item["dry_run_exit"]))
    for key in ("provisional_config", "policy", "entry"):
        verified(item[key])
        require(registration[key] == item[key], "DAILY_BOARD_ENTRY_CHANGED")
    for pin in item["original_code_pins"]:
        verified(pin)
        require(pin in registration["original_programs"], "DAILY_ORIGINAL_PROGRAM_CHANGED")
    require(registration["board_root"] == item["board_root"] and
            registration["scope"] == "other39-daily6.51.2023" and control["dry_run"] is True
            and status["native_exit"] == 0 and len(control["tasks"]) == 1
            and control["tasks"][0]["identity"] == item["control_identity"]
            and control["versions"]["scope_sha256"] == item["scope_identity"], "DAILY_CONTROL_PLAN_CHANGED")
    board = Path(item["board_root"])
    final = {s:(board/s).is_file() for s in ("config.json","EXPECTED_READY.json","ORACLE_ROOT_ACCEPTANCE.json")}
    ready = all(final.values())
    return (76 if ready else 75), {"status": "FINAL_BOARD_REQUIRES_NEW_SIGNED_BINDING" if ready else "BOARD_FINAL_PLAN_INCOMPLETE",
                                  "scope": registration["scope"], "dry_run_control_identity": item["control_identity"],
                                  "final_controls_present":final, "state_present":(board/"state").is_dir(),
                                  "final_control_bodies_opened":False, "allow_execution":False}


def lock_snapshot(binds):
    item = binds["lock"]
    path = Path(item["path"])
    require(path.resolve() == path and path.is_file(), "ORIGINAL_SHARED_LOCK_PATH_CHANGED")
    stat = path.stat()
    listed = subprocess.run(["lsof", "-nP", "-t", "--", str(path)], capture_output=True,text=True,timeout=5)
    pids = sorted({int(p) for p in listed.stdout.splitlines() if p.isdecimal()})
    fiscal_owner = None
    try:
        identity = json.loads(signed_file(Path(item["fiscal_identity"]))[0])
        fiscal = json.loads(signed_file(Path(item["fiscal_admission"]))[0])
    except (ValueError, OSError):
        pass
    else:
        if (fiscal["lock_device"],fiscal["lock_inode"]) == (stat.st_dev,stat.st_ino) == (
                identity["inherited_lock_device"],identity["inherited_lock_inode"]):
            fiscal_owner={"admission_pid":identity["ppid"],"native_pid":identity["pid"],
                          "both_seen_by_lsof":{identity["ppid"], identity["pid"]} <= set(pids)}
    return 0, {"path":str(path),"device":stat.st_dev,"inode":stat.st_ino,"observed_open_pids":pids,
               "lsof_exit":listed.returncode,"fiscal_binding":fiscal_owner,"flock_attempted":False,
               "install_requires_existing_holder_to_stop":False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["verify-install", "verify-runtime", "monthly", "daily", "observe-lock"])
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--path-sha256", required=True)
    args = parser.parse_args()
    root = Path(__file__).absolute().parent
    require(root.resolve() == root and Path(__file__).resolve() == root/"entry.py", "USE_VERSIONED_ENTRY_PATH")
    install = check_tree(root, args.manifest_sha256, args.path_sha256)
    code = 0
    if args.operation == "verify-install":
        result = install
    elif args.operation == "verify-runtime":
        native = load_supervisor(args.manifest_sha256, args.path_sha256)
        result = {"label": native.__name__, "supervisor": str(Path(native.__file__).resolve()),
                  "native_phase":native.phase.__name__, "core":{k:sys.modules[k].__file__ for k in CORE}}
    else:
        binds = json.loads(signed_file(root / CONTROLS)[0])
        require(Path(binds["project_root"]).resolve() == Path(binds["project_root"]), "PROJECT_ROOT_DRIFT")
        code, result = {"monthly": monthly_control, "daily": daily_control, "observe-lock": lock_snapshot}[args.operation](binds)
    print(json.dumps(result | {"version_path":install["root_path"],"real_task_started":False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError) as error:
        print(json.dumps({"status":"REFUSED","reason":str(error),"real_task_started":False},ensure_ascii=False),file=sys.stderr)
        sys.exit(2)

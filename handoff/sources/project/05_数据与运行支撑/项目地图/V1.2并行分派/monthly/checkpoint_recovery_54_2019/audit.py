"""Shared read-only provenance and scoped evidence helpers for month61.54.2019."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
import json
import os
import resource
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
WAVE = HERE.parent / "wave28"
PROJECT = ROOT / "因子研究与量化选股"
PIPE = PROJECT / "本地自动流水线_2026-12-03"
HIST = PROJECT / "Goal接手推进_2026-12-03"
SID = "month61.54.2019"
BUCKET, YEAR = 54, 2019
TAGS = ("H2_07", "H2_08")
OLD_KEYS, NEW_KEYS, FULL_KEYS, SAMPLES = 24949, 3660, 28609, 1464
OLD = HIST / "month61_remaining_native"
OUT = OLD / "runs" / SID
GC = HIST / "month61_gc_execution_v1"
ATTEMPT = OLD / "native_state/attempts" / SID / "compute-001"
AXIS_BLOB = PROJECT / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_正式月度61网格与列式原型_v66/eligibility_axes.npz"
CAP = 1 << 30
ALLOW_BODY = {AXIS_BLOB}
READ_BODY = Counter()
DENIED = []
KINDS = {".parquet", ".zip", ".gz", ".arrow", ".feather", ".db", ".sqlite", ".sqlite3", ".zst", ".npz", ".csv"}


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def peak():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


def audit(event, args):
    mutate = {
        "os.mkdir": 1, "os.remove": 1, "os.rmdir": 1, "os.rename": 2,
        "os.link": 2, "os.symlink": 2, "os.chmod": 1, "os.utime": 1,
        "os.truncate": 1, "os.setxattr": 1, "os.removexattr": 1,
    }
    if event in mutate:
        need(all(Path(p).resolve().is_relative_to(HERE) for p in args[:mutate[event]]),
             "MUTATION_OUTSIDE_PRIVATE_DIRECTORY")
    if event == "socket.connect":
        raise ValueError("NO_NETWORK")
    if event != "open" or isinstance(args[0], int):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    need(path.name not in {"v12-heavy.lock", "export.lock"}
         and "v12-heavy" not in path.name, "NO_SHARED_LOCK_OPEN")
    if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
        need(path.is_relative_to(HERE), "WRITE_OUTSIDE_PRIVATE_DIRECTORY")
        return
    if path.suffix.lower() in KINDS:
        if path not in ALLOW_BODY:
            DENIED.append(str(path))
            raise ValueError("UNAPPROVED_BINARY_READ:" + str(path))
        READ_BODY[str(path)] += 1
    need(peak() < CAP, "PRIVATE_AUDIT_RSS_CAP")


def raw_pin(path, body):
    return {"path": str(path), "bytes": len(body), "sha256": sha256(body).hexdigest()}


def read(path, expected=None):
    path = Path(path)
    with path.open("rb") as handle:
        raw = handle.read((32 << 20) + 1)
    need(len(raw) <= 32 << 20, "SINGLE_BUFFER_LIMIT")
    if expected is not None:
        need(raw_pin(path, raw) == expected, "PIN_DRIFT:" + str(path))
    return raw


def pin(path):
    return raw_pin(path, read(path))


def doc(path):
    return json.loads(read(path))


def checked(ref):
    return json.loads(read(ref["path"], ref))


def record(path, data):
    with path.open("x") as handle:
        json.dump(data, handle, ensure_ascii=False, indent=2, allow_nan=False)
        handle.write("\n")


def switched_failure(callback, expected):
    try:
        callback()
    except ValueError as error:
        need(str(error).startswith(expected), "UNEXPECTED_REFUSAL:" + str(error))
        return str(error)
    raise AssertionError("REFUSAL_EXPECTED:" + expected)


def load_originals(case):
    sys.path.insert(0, str(PIPE / "month61_autonomous_v1"))
    import annual
    import controls
    sys.path.insert(0, str(PIPE / "month61_first_batch_adoption_v1"))
    import annual_entry as first
    sys.path.insert(0, str(GC))
    import gc_common

    node, old = gc_common.job(SID)
    need(old == checked(case["old_node"]), "ORIGINAL_LOGICAL_NODE_CHANGED")
    bridge = doc(ATTEMPT / "RUNTIME_LOGICAL_BRIDGE.json")
    need(bridge["runtime_task_identity"] == node["identity"]
         and bridge["logical_task_identity"] == old["identity"]
         and bridge["actual_command"] == node["task"]["command"]
         and bridge["runtime_node"] == pin(GC / "nodes" / f"{SID}.json"),
         "ORIGINAL_RUNTIME_TO_LOGICAL_BINDING")
    adoption = old["execution_scope"]
    policy = checked(adoption)
    for ref in policy["code"].values():
        read(ref["path"], ref)
    inventory = checked(policy["inventory"])
    row, = [r for r in inventory["rows"] if (r["bucket"], r["year"]) == (BUCKET, YEAR)]
    schedule = checked(inventory["a97_schedule"])
    schedule_bucket, = [r for r in schedule["buckets"] if r["bucket"] == BUCKET]
    job, = [r for r in schedule_bucket["year_jobs"] if r["year"] == YEAR]
    plan = checked(case["plan"])
    axis_pin = policy["code"]["axis"]
    axis = controls.module("_recovery_original_axis", Path(axis_pin["path"]), axis_pin)
    need(axis.formal_plan(BUCKET, YEAR, axis.authority()) == plan, "REBUILT_A92_PLAN_DRIFT")
    c79_manifest = axis.C79 / "delivery_manifest.json"
    c79 = json.loads(axis.load_frozen(c79_manifest, axis.C79_SHA))
    recipe_ref, = [p for p in c79["files"] if p["relative_path"] == "axis_recipe.json"]
    recipe = json.loads(axis.load_frozen(axis.C79 / recipe_ref["relative_path"], recipe_ref))
    source = checked(row["source_readset"])
    prepared = source["base_input_manifest"]
    choose = policy["annual"][SID] | {"years": [YEAR]}
    release = checked(choose["oracle_scope"])
    complete = checked(checked(prepared)["input_complete"])
    index = checked(case["prep_index"])
    need(source["overlay"] is None and row["overlay_keys"] == job["overlay_keys"] == 0
         and source["input_index"] == case["prep_index"]
         and release["prepared_parts"] == source["base_readset"]["parts"]
         and release["public_reference_pins"] == complete["public_references"]
         == source["base_readset"]["public_reference_pins"], "PRODUCTION_AND_ORACLE_PROVENANCE")
    refs = {
        "runtime_node": bridge["runtime_node"],
        "runtime_bridge": pin(ATTEMPT / "RUNTIME_LOGICAL_BRIDGE.json"),
        "runtime_code_release": bridge["code_release"],
        "logical_node": case["old_node"],
        "adoption": adoption,
        "a97_schedule": inventory["a97_schedule"],
        "a97_readset": row["source_readset"],
        "original_input_metadata_acceptance": source["input_acceptance"],
        "a92_code_and_b_oracle": policy["code"],
        "prepared_manifest": prepared,
        "prepared_control_pins": complete["controls"],
        "no_fallback_to_raw_source": checked(prepared)["no_fallback_to_source"],
        "prepared_part_pins": source["base_readset"]["parts"],
        "calendar_and_ff_reference_pins": complete["public_references"],
        "original_B_release": choose["oracle_scope"],
        "original_B_ready": choose["expected_ready"],
        "original_B_input_acceptance": choose["input_acceptance"],
        "plan_authority": plan["authority"],
        "c79_classification_recipe": pin(axis.C79 / recipe_ref["relative_path"]),
        "classification": {
            "source_and_cache_metadata_scope": source["input_acceptance_scope"],
            "ordinary_base_only_route": row["route"],
            "overlay_keys": row["overlay_keys"],
            "eligible_security_months": plan["exact_scope"]["eligible_security_months"],
            "native_count": len(plan["exact_scope"]["native_ids"]),
            "formal_source_ids": plan["exact_scope"]["source_ids"],
            "scheduled_clocks": plan["exact_scope"]["scheduled_clocks"],
            "conditional_model": recipe["month_clock_profile"],
            "actual_qualification_published_at": recipe["actual_qualification_published_at"],
            "paired_source_claim_is_conditional": recipe["paired_source_claim_is_conditional"],
            "marketwide_monthly_classes_for_2019": {
                period: recipe["monthly_classes"][period] for period in plan["exact_scope"]["months"]
            },
            "bucket_membership_counts": {p: len(ids) for p, ids in plan["exact_scope"]["membership"].items()},
            "prepared_native_namespace_counts": dict(Counter(k.split(":")[0] for k in index["source_carriers"])),
        },
        "resource": {
            "compute": node["work_resource"], "comparison": node["check_resource"],
            "frozen_job_upper_bytes": job["base_encoded_plus_decoded_upper_bytes"],
            "input_part_bytes": sum(p["bytes"] for p in source["base_readset"]["parts"]),
        },
        "production_input_parts_stat_only": True,
    }
    for ref in [source["input_acceptance"], *complete["controls"]]:
        read(ref["path"], ref)
    for ref in [*release["prepared_parts"], *release["public_reference_pins"].values()]:
        path = Path(ref["path"])
        need(path == path.resolve() and path.is_file() and path.stat().st_size == ref["bytes"],
             "AUTHORIZED_INPUT_FILE_STAT_DRIFT")
    data = (annual, controls, first, node, old, policy, choose, job, plan, prepared, refs)
    return data


def load_case():
    return doc(HERE / "PREFLIGHT.json")["case"]

"""Read-only provenance and frozen B partial comparison for month61.41.2012."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
import json
import os
import resource
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
WAVE = HERE.parent / "wave28"
PROJECT = ROOT / "因子研究与量化选股"
PIPE = PROJECT / "本地自动流水线_2026-12-03"
HIST = PROJECT / "Goal接手推进_2026-12-03"
SID = "month61.41.2012"
OLD = HIST / "month61_remaining_native"
OUT = OLD / "runs" / SID
GC = HIST / "month61_gc_execution_v1"
ATTEMPT = OLD / "native_state/attempts" / SID / "compute-001"
AXIS_BLOB = PROJECT / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_正式月度61网格与列式原型_v66/eligibility_axes.npz"
CAP = 1 << 30
MAX_PRIVATE = 64 << 20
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
    if path.is_relative_to(ROOT) and path.suffix.lower() in KINDS:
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
    row, = [r for r in inventory["rows"] if (r["bucket"], r["year"]) == (41, 2012)]
    schedule = checked(inventory["a97_schedule"])
    schedule_bucket, = [r for r in schedule["buckets"] if r["bucket"] == 41]
    job, = [r for r in schedule_bucket["year_jobs"] if r["year"] == 2012]
    plan = checked(case["plan"])
    axis_pin = policy["code"]["axis"]
    axis = controls.module("_recovery_original_axis", Path(axis_pin["path"]), axis_pin)
    need(axis.formal_plan(41, 2012, axis.authority()) == plan, "REBUILT_A92_PLAN_DRIFT")
    c79_manifest = axis.C79 / "delivery_manifest.json"
    c79 = json.loads(axis.load_frozen(c79_manifest, axis.C79_SHA))
    recipe_ref, = [p for p in c79["files"] if p["relative_path"] == "axis_recipe.json"]
    recipe = json.loads(axis.load_frozen(axis.C79 / recipe_ref["relative_path"], recipe_ref))
    source = checked(row["source_readset"])
    prepared = source["base_input_manifest"]
    choose = policy["annual"][SID] | {"years": [2012]}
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
            "marketwide_monthly_classes_for_2012": {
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


def audit_relocation(case, originals, work):
    annual, controls, _, node, old, policy, choose, _, plan, prepared, _ = originals
    checkpoint = controls.module("_recovery_original_checkpoint", Path(case["original_checkpoint_guard"]["path"]),
                                 case["original_checkpoint_guard"])
    stored = checked(case["scope_ref"])
    correct = dict(task_id=SID, task_identity=old["identity"], adoption=old["execution_scope"],
                   axis=plan["exact_scope"]["canonical_keys_sha256"], expectation=choose["expected_ready"],
                   prepared=prepared, version=1, effects=False)
    need(stored == correct, "ORIGINAL_LOGICAL_SCOPE_FIELDS_CHANGED")
    previous_copy = checked(case["isolated_copy_controls"])
    candidate = previous_copy | {"task_identity": sha256(
        (str(Path(case["isolated_copy_controls"]["path"]).parent) + SID).encode()).hexdigest()}
    drift = {k: {"original": stored[k], "supplied": candidate[k]} for k in stored if stored[k] != candidate[k]}
    need(set(drift) == {"task_identity"}, "PREVIOUS_PROBE_FIELD_SET")
    case_copy = work / "byte_exact_copy"
    scope_files = [case[key] for key in ("scope_ref", "plan", "compute_binding", "native_attempt_stamp")]
    commit_refs = list(case["parts"].values())
    data_refs = case["wire_verified_files"]
    for ref in [*scope_files, *commit_refs, *data_refs]:
        source = Path(ref["path"])
        relative = source.relative_to(OUT)
        new = case_copy / relative
        new.parent.mkdir(parents=True, exist_ok=True)
        with new.open("xb") as handle:
            handle.write(read(source, ref))
        ALLOW_BODY.add(new)
        need(pin(new)["sha256"] == ref["sha256"], "BYTE_COPY_SHA_MISMATCH")
        if source.suffix == ".parquet" and source.parent.name == "native_coordinates":
            coord = source.with_suffix(".json")
            need(doc(coord) == ref, "COORDINATE_PIN_DRIFT")
            with new.with_suffix(".json").open("xb") as handle:
                handle.write(read(coord))
    new_candidate = correct | {"task_identity": sha256((str(case_copy) + SID).encode()).hexdigest()}
    env = dict(identity=new_candidate["task_identity"], task=SID, mode="checkpoint", index=2)
    error = switched_failure(lambda: checkpoint.init(case_copy, new_candidate, env),
                             "CHECKPOINT_SCOPE_VERSION_OR_INPUT_DRIFT")

    stamp = checked(case["native_attempt_stamp"])
    copied_scope, copied_pin = checkpoint.document(case_copy / "scope.json")
    need(copied_scope == correct and stamp["scope"] == case["scope_ref"]
         and copied_pin["path"] != stamp["scope"]["path"]
         and all(copied_pin[k] == stamp["scope"][k] for k in ("bytes", "sha256")), "STAMP_RELOCATION_FIELDS")
    prior = checkpoint.prior_native({"directory": ATTEMPT.with_name("compute-002")}, stamp)
    need(prior == case["original_attempt_proof"], "PRIOR_SCHEDULER_PROOF_DRIFT")

    a92 = Path(policy["code"]["launcher"]["path"]).parent
    v71 = a92.parent / "A_月度61无损存储校准_v71"
    codec_path = v71 / "codec.py"
    codec = controls.module("_recovery_a92_codec", codec_path,
                            "27b813f19f62cf3bf50e87cf83500169f06b4a00aada2d533a6b7aff6e9b7fe1")
    geometry_path = v71 / "pilot_v1/format_contract.json"
    need(pin(geometry_path)["sha256"] == "1fda692c86ed72441966f09637c9e0f7bed0001bad634ba4918e7b0252031d64",
         "ORIGINAL_GEOMETRY_DRIFT")
    guard = controls.module("_recovery_a92_guard", a92 / "commit_guard.py", case["original_commit_verifier"])
    versions = [case["original_commit_verifier"]["sha256"], policy["code"]["launcher"]["sha256"],
                policy["code"]["runtime"]["sha256"]]
    commits = {tag: checked(ref) for tag, ref in case["parts"].items()}
    identities = {r["identity"] for r in commits.values()}
    need(len(identities) == 1, "MULTIPLE_ORIGINAL_RUN_IDENTITIES")
    identity, = identities
    verifier = guard.CommitVerifier(codec, doc(geometry_path), *versions, "REAL", identity, peak, CAP, [])
    part_nodes = {
        f"{phase}_{node['sequence']:02d}": (phase, group["periods"], node)
        for phase, group in plan["phase_keys"].items() for node in group["microbatches"]
    }
    need(sorted(commits) == sorted(part_nodes)[:len(commits)], "ORIGINAL_NOT_EXACT_PREFIX")
    first_tag = sorted(commits)[0]
    phase, _, part_node = part_nodes[first_tag]
    copy_error = switched_failure(lambda: verifier.verify(case_copy / "baseline" / first_tag, phase, part_node),
                                  "CHECKPOINT_EXACT_FILE_REFERENCE:coordinates")
    verifier = guard.CommitVerifier(codec, doc(geometry_path), *versions, "REAL", identity, peak, CAP, [])
    states = Counter()
    for tag, commit in sorted(commits.items()):
        phase, _, part_node = part_nodes[tag]
        need(verifier.verify(OUT / "baseline" / tag, phase, part_node) == commit, "ORIGINAL_COMMIT_READBACK")
        states.update(commit["states"])
    need(set(verifier.paths) == {p["path"] for p in data_refs} and dict(states) == case["state_counts"],
         "A92_VERIFIER_BODY_INVENTORY_OR_STATES")
    # Same published CLI, with a private explicit destination. The entry checks it
    # before reading approval or scheduler state, so it cannot open any live run.
    command = [sys.executable, "-B", str(Path(policy["code"]["annual"]["path"])), "compute", SID,
               old["execution_scope"]["path"], old["execution_scope"]["sha256"], str(case_copy)]
    trial = subprocess.run(command, capture_output=True, text=True, timeout=10, cwd=HERE)
    need(trial.returncode != 0 and "MONTH61_EXACT_ANNUAL_OUTPUT" in trial.stderr, "UNEXPECTED_ANNUAL_CLI_OUTCOME")
    record(work / "ANNUAL_CLI_REFUSAL.json", dict(argv=command, exit=trial.returncode,
                                                stdout=trial.stdout, stderr=trial.stderr))
    process = subprocess.run(["ps", "-ww", "-p", f"{stamp['group']},{stamp['pid']}",
                              "-o", "pid=,ppid=,pgid=,stat=,rss=,start=,command="],
                             capture_output=True, text=True, timeout=10)
    pending = [p.name for p in OUT.glob("*_pending_*")]
    missing = {k: part_nodes[k][2]["keys"] for k in sorted(part_nodes.keys() - commits.keys())}
    need(missing == case["remaining_parts"] and not (case_copy / "producer_attempts/002").exists(), "PREFIX_COUNTS")
    result = {
        "status": "PRIVATE_COPY_REFUSALS_REPRODUCED_ORIGINAL_A92_WIRE_VERIFIED",
        "wave28_supplied_field_diff": drift,
        "logical_identity": old["identity"], "runtime_identity": node["identity"],
        "frozen_inputs_and_axis_field_differences": {},
        "original_gc_mode": node["mode"], "original_gc_attempt": node["attempt"],
        "original_gc_max_attempts": node["task"]["max_attempts"], "original_gc_retained_keys": node["retained_keys"],
        "original_gc_output": node["task"]["outputs"],
        "private_copy_result": error, "native_annual_cli_exit": trial.returncode,
        "copied_commit_verifier_refusal": copy_error,
        "coordinate_pin_example": commits[first_tag]["coordinate_pins"][0],
        "copied_scope_pin": copied_pin, "original_stamp_scope_pin": stamp["scope"],
        "original_compute_binding_plan_pin": checked(case["compute_binding"])["plan"],
        "copied_plan_pin": pin(case_copy / "plan.json"),
        "original_prior_native": prior, "original_has_native_exit": (ATTEMPT / "exit.json").exists(),
        "original_process_ps": process.stdout.splitlines(), "original_pending_directories_excluded": pending,
        "A92_wire_verified_parquet_files": len(set(verifier.paths)),
        "A92_original_wire_bytes_read": verifier.owned_bytes, "states": dict(states),
        "committed_keys": sum(states.values()), "missing_parts": missing, "new_calculated_keys": 0,
        "private_copy": str(case_copy), "full_B_run_started": False, "formal_credit_delta": 0,
    }
    return result, part_nodes, identity, commits, versions


def compare_prefix(case, originals, relocation):
    _, controls, first, _, _, policy, choose, job, plan, prepared, _ = originals
    _, parts, identity, commits, versions = relocation
    check_ref = policy["code"]["check"]
    check = controls.module("_recovery_original_b_entry", Path(check_ref["path"]), check_ref)
    first.ORACLE_HOME = Path(choose["oracle_scope"]["path"]).parent
    first.PROOF_STATUS = "OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY"
    # This is the original remaining-native bridge's owned-oracle binding.
    context_function = first.owned_context(check, check_ref)
    kernel = check.load_source("_recovery_frozen_b108", check.B108, check.B108_SHA)
    context, clocks = context_function(check.Controls(), kernel, plan, job, prepared, choose)
    _, validator = kernel.engine_for(context)
    cross, axis, bootstrap_bytes = validator.load_b72()
    c = axis.Control()
    geometry = cross.prepared_geometry(c)
    modules = cross.bootstrap(c)
    comparator, base, b66, core, codec, public_models = modules
    cross.pa.set_cpu_count(2)
    cross.pa.set_io_thread_count(2)
    budget = comparator.OutputReadBudget(validator.CAPS["encoded"], validator.CAPS["arrow"], CAP, peak)
    refs = context["refs"]
    profile = context["annual"]["profile"]
    contracts, receipt, expected, nodes, index = validator.load_expectations(c, budget, refs, {"2012": profile}, core)

    def public_read(path, ref, role="control"):
        if role == "public":
            need(clocks[path.name] == ref, "FROZEN_PUBLIC_REFERENCE")
            return budget.get(path, ref, "current_payload")
        return c.get(path, ref)

    clock_models = public_models(SimpleNamespace(get=public_read), receipt)
    need(all(clock_models[0][a["observation_endpoint"]].isoformat() == a["baseline_B53_at"]
             for a in profile["axes"].values()), "ORIGINAL_PUBLIC_REFERENCE_CLOCKS")
    build = dict(zip(("commit_verifier_sha256", "checkpoint_launcher_sha256",
                      "checkpoint_runtime_config_sha256"), versions))
    build["commit_schema_version"] = commits[sorted(commits)[0]]["commit_schema_version"]
    comparator.PROFILES["_RETAINED_PREFIX_REVIEW"] = build
    full = {(p, n, s, "raw") for p, natives in profile["membership"].items()
            for n in natives for s in plan["exact_scope"]["source_ids"]}
    prefix = {k for tag in commits for k in full if k[0] in parts[tag][1] and k[1] in parts[tag][2]["native_ids"]}
    selected = set(expected) & prefix
    need(len(prefix) == 21716 and len(expected) == 1464, "PARTIAL_STRUCTURE_OR_SAMPLE_AXIS")
    members = {p["path"]: p for p in case["wire_verified_files"]}
    for path in [Path(p) for p in members]:
        if path.parent.name == "native_coordinates":
            coord = path.with_suffix(".json")
            members[str(coord)] = pin(coord)
    branch = cross.ScopedBranch(OUT, identity, list(members.values()), list(case["parts"].values()),
                                budget, len(commits))
    counts = Counter()
    independent = base.independent_codec(codec, counts)
    independent.VERSION = codec.VERSION
    ticker = base.LeafClock(geometry, clock_models, b66)
    row_check = b66.ResultComparison(prefix, profile["axes"], contracts, origin="REAL", run_identity=identity)
    native_caps = {n: max(profile["axes"][m]["observation_endpoint"]
                          for m, ids in profile["membership"].items() if n in ids)
                   for n in plan["exact_scope"]["native_ids"]}
    sidecars, registered, tested = {}, set(), set()
    sample_states, differences, structural = Counter(), [], []
    samples_by_part = {}
    max_error = 0.0
    exact_bits = 0
    for tag in sorted(commits):
        phase, periods, node = parts[tag]
        subset = {k for k in prefix if k[0] in periods and k[1] in node["native_ids"]}
        commit, rows = comparator.decode_bound(branch, "_RETAINED_PREFIX_REVIEW", phase, node, subset,
                                                b66, independent, geometry, sidecars)
        need(commit == commits[tag], "INDEPENDENT_READER_EXACT_COMMIT_BYTES")
        for ref in commit["coordinate_pins"]:
            path = Path(ref["path"])
            if path not in registered:
                native = int(path.stem)
                ticker.add(sidecars[path][2], native, native_caps[native])
                registered.add(path)
        samples_by_part[tag] = 0
        for row in rows:
            key = b66.key(row)
            try:
                row_check.add(row)
                need(row["scope_profile"] == cross.SCOPE
                     and row["kernel_scope_profile"] == "A69_MONTH61_DENSE08_AND_B5_OVERLAY_CALIBRATION_CLOSE_PLUS_ONE_V1"
                     and row["source_file_id"] == base.RTC["source_file_id"]
                     and row["source_snapshot_id"] == base.RTC["source_snapshot_id"]
                     and row["physical_locator_convention"] == core.SUFFIX
                     and row["assumed_model_id"] == core.MODE and row["qualification_model_id"] == core.QUAL
                     and row["commit_schema_version"] == build["commit_schema_version"]
                     and all(row.get(field) is None for field in
                             ("actual_qualification_published_at", "actual_published_available_at",
                              "actual_historical_publication_at", "actual_historical_available_at")),
                     "FROZEN_B_ARCHIVE_ROLES")
                if key[2] in core.RF_NAMES:
                    need(row.get("FF3_is_boolean_only") is True
                         and row.get("RF_role") == "JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609", "B_REFERENCE_ROLE")
                else:
                    need(row.get("input_role_units") == contracts[key[2]]["input_fields"], "B_FROZEN_FIELD_ROLE_UNITS")
                need(ticker.audit(row) == b66.clock(row["latest_input_available_at"]), "B_EXACT_LEAF_CLOCK")
            except (ValueError, TypeError, KeyError) as error:
                structural.append({"key": key, "error": str(error)})
            if key in selected:
                tested.add(key)
                samples_by_part[tag] += 1
                wanted = expected[key]
                sample_states[row["state"]] += 1
                bad, detail = core.compare_row(row, wanted, index, nodes, base.RTC, identity)
                if row["state"] == wanted["state"] == "FINITE":
                    max_error = max(max_error, abs(row["raw_value"] - wanted["raw_value"]))
                    exact_bits += b66.bits(row["raw_value"]) == wanted["raw_float64_bits"]
                if bad:
                    differences.append({"key": key, "fields": bad, "details": detail})
    branch.check_all_used()
    need(tested == selected and counts["typed_rows"] == len(prefix), "EXACT_AVAILABLE_SAMPLE_SET")
    need(len(row_check.fingerprints) == len(prefix) or structural, "INDEPENDENT_PREFIX_KEYSET")
    missing = sorted(set(expected) - selected)
    return {
        "status": "RETAINED_PREFIX_B_COMPARISON_DIFFERENCES" if structural or differences
                  else "PASS_RETAINED_PREFIX_B_COMPARISON_ONLY",
        "comparison_route": "B108 loads frozen B76/B72/B70/B69/B66/C78 primitives on the exact retained prefix",
        "full_year_B_receipt": None, "annual_B_denominator": context["summary"],
        "structural_keys_read": len(prefix), "expected_annual_samples": len(expected),
        "sample_keys_compared": len(tested), "sample_keys_missing": len(missing),
        "compared_sample_key_sha256": kernel.digest(kernel.canonical(sorted(tested))),
        "missing_sample_key_sha256": kernel.digest(kernel.canonical(missing)),
        "missing_sample_counts_by_period": dict(Counter(k[0] for k in missing)),
        "samples_by_part": samples_by_part, "actual_sample_states": dict(sample_states),
        "actual_prefix_states": dict(row_check.states), "structural_differences": structural,
        "sample_differences": differences, "max_finite_sample_abs_error": max_error,
        "exact_finite_sample_bits": exact_bits, "tolerance": kernel.TOLERANCE,
        "typed_order_wire": dict(counts), "modeled_clock_and_locator_counts": dict(ticker.counts),
        "frozen_comparison_rss_cap": CAP, "B_read_event_counts": dict(budget.counts),
        "B_read_events": budget.events, "B_bootstrap_control_bytes": bootstrap_bytes,
    }


def main():
    began = time.monotonic()
    started_local = datetime.now().astimezone().isoformat()
    work = HERE / sys.argv[1]
    need(work.parent == HERE and not work.exists(), "NEW_PRIVATE_INVOCATION")
    work.mkdir()
    sys.addaudithook(audit)
    case, = [c for c in doc(WAVE / "checkpoint_review/CHECKPOINT_READBACK.json")["checkpoint_cases"] if c["scope"] == SID]
    ready = checked(case["frozen_expected_ready"])
    for ref in [*case["wire_verified_files"], *ready["files"]]:
        ALLOW_BODY.add(Path(ref["path"]))
    try:
        originals = load_originals(case)
        record(work / "PROVENANCE.json", originals[-1])
        relocation = audit_relocation(case, originals, work)
        record(work / "RELOCATION_AND_A92.json", relocation[0])
        result = compare_prefix(case, originals, relocation)
        record(work / "B_PREFIX_COMPARISON.json", result)
        print(result["status"], result["structural_keys_read"], result["sample_keys_compared"],
              result["sample_keys_missing"], flush=True)
    finally:
        artifact_refs = [case[k] for k in ("scope_ref", "plan", "compute_binding", "native_attempt_stamp")]
        checked_refs = [*artifact_refs, *case["parts"].values(), *case["wire_verified_files"]]
        unchanged = all(pin(Path(ref["path"])) == ref for ref in checked_refs)
        output_bytes = sum(p.stat().st_size for p in work.rglob("*") if p.is_file())
        record(work / "RESOURCE_AND_READBACK.json", dict(
            elapsed_seconds=time.monotonic() - began, peak_rss_bytes=peak(), cap_bytes=CAP,
            output_budget_bytes=MAX_PRIVATE, output_bytes=output_bytes, audited_body_opens=dict(READ_BODY),
            denied_body_opens=DENIED, original_pins_unchanged=unchanged, original_pins_rechecked=len(checked_refs),
            started_local=started_local, finished_local=datetime.now().astimezone().isoformat()))
        need(unchanged and peak() < CAP and output_bytes <= MAX_PRIVATE, "POSTCHECK_BUDGET_OR_ORIGINAL_DRIFT")


if __name__ == "__main__":
    main()

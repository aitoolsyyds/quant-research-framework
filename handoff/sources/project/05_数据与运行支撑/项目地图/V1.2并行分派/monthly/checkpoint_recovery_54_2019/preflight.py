"""Verify the original entrance, committed prefix, and candidate-only cache coverage."""
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
import json
import subprocess
import sys

import audit as a
from check_mixed import inventory

CODEC_SHA = "27b813f19f62cf3bf50e87cf83500169f06b4a00aada2d533a6b7aff6e9b7fe1"
GEOMETRY_SHA = "1fda692c86ed72441966f09637c9e0f7bed0001bad634ba4918e7b0252031d64"


def cli_refusal(argv, message):
    invocation = subprocess.run(argv, cwd=a.HERE, capture_output=True, text=True, timeout=20)
    a.need(invocation.returncode != 0 and message in invocation.stderr, "CLI_GUARD_OUTCOME:" + invocation.stderr)
    return dict(argv=argv, exit=invocation.returncode, stdout=invocation.stdout, stderr=invocation.stderr)


def run():
    scan_path = a.WAVE / "WHOLE_HORIZON_RETAINED_SCAN.json"
    scan_pin = a.pin(scan_path)
    scan = a.checked(scan_pin)
    row, = [r for r in scan["other_retained_partial_controls"] if r["scope"] == a.SID]
    a.need(Path(row["historical_root"]) == a.OUT and row["state"] == "INCOMPLETE_CHECKPOINT_SET"
           and row["full_expected_keys"] == a.FULL_KEYS and row["total_expected_parts"] == 16
           and row["matched_structural_keys"] == a.OLD_KEYS and row["missing_parts"] == list(a.TAGS)
           and not row["mismatched_commit_controls"] and not row["matching_complete_markers"], "WAVE28_DECLARATIONS")
    plan_ref, = row["plans"]
    trust = a.doc(a.GC / "NODE_MANIFEST.json")
    runtime_record, = [r for r in trust["jobs"] if r["scope"] == a.SID]
    node = a.checked(runtime_record["node"])
    old = a.checked(node["runtime_binding"]["original_node"])
    policy = a.checked(old["execution_scope"])
    binding = a.doc(a.OUT / "compute_binding.json")
    manifest = a.checked(binding["prepared_manifest"])
    complete = a.checked(manifest["input_complete"])
    index_ref, = [ref for ref in complete["controls"] if Path(ref["path"]).name == "native_index.json"]
    b_ready = a.checked(policy["annual"][a.SID]["expected_ready"])["years"][str(a.YEAR)]
    case = dict(old_node=node["runtime_binding"]["original_node"], scope_ref=a.pin(a.OUT / "scope.json"),
                plan=plan_ref, prep_index=index_ref, compute_binding=a.pin(a.OUT / "compute_binding.json"),
                native_attempt_stamp=a.pin(a.OUT / "producer_attempts/001/started.json"),
                parts={tag: record["commit"] for tag, record in row["matched_parts"].items()})
    _, controls, first, actual, logical, policy, chosen, job, plan, prepared, proof = a.load_originals(case)
    scope = plan["exact_scope"]
    a.need(actual == node and logical == old and scope["year"] == a.YEAR and scope["bucket"] == a.BUCKET
           and prepared == binding["prepared_manifest"] and manifest["no_fallback_to_source"] is True
           and policy["effects"] is False and policy["stage"] == "calculation_correctness_only"
           and policy["status"] == "DELEGATED_CALCULATION_EXECUTION_SCOPE_NOT_CONTROLLER_ACCEPTANCE",
           "FROZEN_OWNED_BINDING")
    a.need(binding == dict(adoption=old["execution_scope"], effects=False, expected_ready=chosen["expected_ready"],
                           plan=plan_ref, prepared_manifest=prepared), "ORIGINAL_COMPUTE_BINDING")
    identity = dict(task_id=a.SID, task_identity=old["identity"], adoption=old["execution_scope"],
                    axis=scope["canonical_keys_sha256"], expectation=chosen["expected_ready"],
                    prepared=prepared, version=1, effects=False)
    a.need(a.checked(case["scope_ref"]) == identity and b_ready["full_key_sha256"] == identity["axis"]
           and b_ready["full_keys"] == a.FULL_KEYS and b_ready["sample_keys"] == a.SAMPLES,
           "FROZEN_A_AND_B_SCOPE")
    guard_ref = policy["code"]["checkpoint"]
    checkpoint = controls.module("_checkpoint54", Path(guard_ref["path"]), guard_ref)
    stamp = a.checked(case["native_attempt_stamp"])
    a.need(stamp["scope"] == case["scope_ref"] and stamp["task_identity"] == old["identity"]
           and (stamp["index"], stamp["mode"], stamp["group"]) == (1, "fresh", 45917), "OLD_PRODUCER_STAMP")
    native_context = {"directory": a.ATTEMPT.with_name("compute-002")}
    launch_proof = checkpoint.prior_native(native_context, stamp)
    terminal_refusal = a.switched_failure(lambda: checkpoint.prior_native(native_context, stamp, for_check=True),
                                        "FINAL_ADAPTER_NATIVE_EXIT_MISSING")
    process = subprocess.run(["ps", "-ww", "-p", f"{stamp['group']},{stamp['pid']}",
                              "-o", "pid=,ppid=,pgid=,stat=,rss=,start=,command="],
                             capture_output=True, text=True, timeout=10, check=True)
    a.need(any(v.split()[0] == "45917" and v.split()[3].startswith("T")
               for v in process.stdout.splitlines()), "ORIGINAL_STOPPED_WORKER")
    release = a.checked(proof["runtime_code_release"])
    run_ref, = [ref for ref in release["pins"] if ref["path"] == str(a.GC / "run.py")]
    collect_ref, = [ref for ref in release["pins"] if ref["path"] == str(a.GC / "collect.py")]
    gc_run = controls.module("_gc54_run", Path(run_ref["path"]), run_ref)
    collector = controls.module("_gc54_collect", Path(collect_ref["path"]), collect_ref)
    gc_refusal = a.switched_failure(lambda: gc_run.scope_front(a.SID, node),
                                    "UNOWNED_OR_FAILED_TARGET_ATTEMPT_PRESERVED")
    gc_collect = collector.collect_scope(a.SID)
    a.need(gc_collect["status"] == "WAIT_REAL_NATIVE_TERMINAL" and not gc_collect["eligible"],
           "ORIGINAL_COLLECTOR_OUTCOME")
    out = a.HERE / "private_native_probe"
    argv = [sys.executable, "-B", policy["code"]["annual"]["path"], "compute", a.SID,
            old["execution_scope"]["path"], old["execution_scope"]["sha256"], str(out)]
    annual_refusal = cli_refusal(argv, "MONTH61_EXACT_ANNUAL_OUTPUT")
    a92_refusal = cli_refusal([sys.executable, "-B", policy["code"]["launcher"]["path"], "--real",
                              "--run-dir", str(out), "--phase", "baseline", "--bucket", str(a.BUCKET),
                              "--year", str(a.YEAR)], "EXCLUSIVE_THIN_RUN_PATH")
    a.need(not out.exists(), "NATIVE_PROBES_MUST_NOT_CREATE_OUTPUT")
    a.record(a.HERE / f"NATIVE_ENTRY_READBACK_{sys.argv[1]}.json", dict(
        scope=a.SID, original_gc_mode=node["mode"], attempt=node["attempt"], max_attempts=node["task"]["max_attempts"],
        scheduler_resume_policy=node["task"]["resume_policy"], original_runtime_id=node["identity"],
        original_logical_id=old["identity"], scope_front=gc_refusal, collector=gc_collect,
        annual_cli=annual_refusal, a92_cli=a92_refusal, check_native_terminal=terminal_refusal,
        processes=process.stdout.splitlines(), original_exit_present=(a.ATTEMPT / "exit.json").exists(),
        original_launch_pins=launch_proof,
        timeout_seconds=node["task"]["timeout_seconds"], work_resource=node["work_resource"],
        check_resource=node["check_resource"]))

    parts = {f"{half}_{p['sequence']:02d}": (half, p)
             for half, phase in plan["phase_keys"].items() for p in phase["microbatches"]}
    live = {p.name for p in (a.OUT / "baseline").iterdir()}
    a.need(live == set(case["parts"]) == set(sorted(parts)[:14])
           and set(parts) - live == set(a.TAGS), "RETAINED_DIRECTORY_AND_PLAN")
    a.need(sum(part["keys"] for _, part in parts.values()) == a.FULL_KEYS, "ANNUAL_PARTITION")
    declared = {ref["path"]: ref for commit_ref in case["parts"].values()
                for commit in (a.checked(commit_ref),)
                for ref in (*commit["files"].values(), *commit["coordinate_pins"])}
    commits, members, _ = inventory(a.OUT, case["parts"], declared.values())
    payloads = [ref for path, ref in members.items() if path.suffix == ".parquet"]
    case["wire_verified_files"] = payloads
    launcher = Path(policy["code"]["launcher"]["path"])
    v71 = launcher.parent.parent / "A_月度61无损存储校准_v71"
    codec = controls.module("_frozen54_v71", v71 / "codec.py", CODEC_SHA)
    geometry_path = v71 / "pilot_v1/format_contract.json"
    geo_pin = a.pin(geometry_path)
    a.need(geo_pin["sha256"] == GEOMETRY_SHA, "FROZEN_GEOMETRY")
    guard_ref = policy["code"]["guard"]
    guard = controls.module("_frozen54_a92", Path(guard_ref["path"]), guard_ref)
    calculation_id, = {v["identity"] for v in commits.values()}
    versions = [policy["code"][key]["sha256"] for key in ("guard", "launcher", "runtime")]
    verify = guard.CommitVerifier(codec, a.checked(geo_pin), *versions, "REAL", calculation_id, a.peak, a.CAP, [])
    log_rows = [r for r in (a.ATTEMPT / "worker.log").read_text().splitlines() if r.startswith("{")]
    worker_commits = {r["part"]: (r["keys"], r["scope"], r["pid"]) for line in log_rows
                      if (r := json.loads(line))["stage"] == "A80_MICROBATCH_COMMITTED"}
    states = Counter()
    for tag in sorted(commits):
        phase, part = parts[tag]
        body = verify.verify(a.OUT / "baseline" / tag, phase, part)
        a.need(body == commits[tag] and (body["keys"], calculation_id, stamp["pid"]) == worker_commits[tag]
               and row["matched_parts"][tag]["keys"] == body["keys"], "ORIGINAL_WIRE_AND_WORKER_LOG:" + tag)
        states.update(body["states"])
    a.need(set(worker_commits) == live and set(verify.paths) == {p["path"] for p in payloads}
           and sum(states.values()) == a.OLD_KEYS, "RETAINED_KEY_STATE_AND_READSET_CLOSURE")

    inv = a.checked(policy["inventory"])
    inv_row, = [r for r in inv["rows"] if (r["bucket"], r["year"]) == (a.BUCKET, a.YEAR)]
    readset = a.checked(inv_row["source_readset"])
    base = readset["base_readset"]
    index = a.checked(index_ref)
    expected_complete = {r["facts"]["path"]: r["facts"] for r in complete["source_groups"]}
    expected_parts = {r["path"]: r for r in base["parts"]}
    a.need(expected_complete == expected_parts and set(scope["source_ids"]) ==
           set(inv["formal_source_ids"]) == set(readset["source_ids"]) and len(scope["source_ids"]) == 61
           and inv_row["overlay_keys"] == 0 and job["overlay_keys"] == 0
           and job["expected_keys"] == a.FULL_KEYS and job["expected_key_sha256"] == scope["canonical_keys_sha256"]
           and job["base_encoded_plus_decoded_upper_bytes"] == inv_row["prepared_bound_upper"] <= 256 << 20
           and inv_row["source_expectation_keys_sha256"] == b_ready["sample_keys_sha256"]
           and inv_row["source_expectation_keys"] == a.SAMPLES, "A97_A92_B101_SOURCE_SCOPE")
    a.need(all(index[k] in (0, [], {}) for k in ("blocking_input_issues", "duplicate_native_date_rows",
                                                "unknown_assumed_clocks", "base_clock_inconsistency_rows",
                                                "native_coverage_unresolved")), "INDEX_QUALITY_FLAGS")
    wave_ref = policy["code"]["wave"]
    wave = controls.module("_preflight54_a104", Path(wave_ref["path"]), wave_ref)
    _, adapter, _ = wave.components()
    _, runner = adapter.common()
    caps = runner.native_endpoints(scope)
    root = Path(prepared["path"]).parent
    plan_input_paths = set()
    runner.require_prepared_scope(scope, complete, index, root, plan_input_paths)
    owners = {n for tag in a.TAGS for n in parts[tag][1]["native_ids"]}
    frozen_frames = {tuple(frame) for frame in base["production_union_frames"]}
    approved = []
    for native in sorted(owners):
        info = index["observations"][str(native)]
        cap = caps[native]
        a.need(cap <= base["production_native_caps"][str(native)]
               and int(str(native)) == native and native not in base["explicit_base_no_observations"],
               "IN_SCOPE_NATIVE_CAP")
        selected = 0
        for win in info["windows"]:
            if win["day_start"] > cap:
                continue
            ref = expected_parts[win["path"]]
            a.need(Path(win["path"]) in plan_input_paths and ref["sha256"] == win["part_sha256"]
                   and (native, win["source_group"], win["cache_row_group"], win["rows"], win["day_start"],
                        win["day_end"], win["hash"]) in frozen_frames, "A97_FROZEN_CACHE_ROW_RANGE")
            approved.append(dict(path=win["path"], cache_rg=win["cache_row_group"], native=native,
                                 sha256=win["hash"], part_sha256=ref["sha256"], indexed_rows=win["rows"],
                                 first_date=win["day_start"], last_date=win["day_end"], cap=cap))
            selected += win["rows"]
        a.need(selected > 0, "MISSING_NATIVE_CACHE_COVERAGE")
    a.need(len({(w["path"], w["cache_rg"]) for w in approved}) == len(approved) and len(owners) == 10,
           "TWO_MISSING_BLOCK_NATIVE_SETS")
    for ref in proof["calendar_and_ff_reference_pins"].values():
        a.ALLOW_BODY.add(Path(ref["path"]))
        a.read(ref["path"], ref)
    a.need(all(datetime.fromisoformat(clock["signal_available_at"]) ==
               datetime.fromisoformat(clock["observation_ready_at"]) + timedelta(seconds=1)
               and clock["qualification_model_clock"] == clock["signal_available_at"]
               for clock in scope["scheduled_clocks"].values()), "ORIGINAL_CONDITIONAL_MONTHLY_CLOCK")

    check_ref = policy["code"]["check"]
    check = controls.module("_preflight54_b", Path(check_ref["path"]), check_ref)
    first.ORACLE_HOME = Path(chosen["oracle_scope"]["path"]).parent
    first.PROOF_STATUS = "OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY"
    bound = first.owned_context(check, check_ref)
    kernel = check.load_source("_preflight54_b108", check.B108, check.B108_SHA)
    b_context, _ = bound(check.Controls(), kernel, plan, job, prepared, chosen)
    a.need(b_context["summary"]["sample_keys"] == a.SAMPLES
           and b_context["summary"]["sample_sha"] == b_ready["sample_keys_sha256"], "EXACT_B_FIXED_SAMPLE_RELEASE")
    pending = [p.name for p in a.OUT.iterdir() if "_pending_" in p.name]
    missing = {tag: parts[tag][1]["keys"] for tag in a.TAGS}
    a.need(missing == dict(H2_07=1830, H2_08=1830) and sum(missing.values()) == a.NEW_KEYS,
           "EXACT_MISSING_KEYS")
    a.record(a.HERE / "PREFLIGHT.json", dict(
        status="FROZEN_READSET_COVERS_EXACT_MISSING_BLOCKS", scope=a.SID, scan=scan_pin, case=case,
        provenance=proof, original_calculation_id=calculation_id, original_states=dict(states),
        original_read_events=len(verify.paths), original_parquet_read_bytes=verify.owned_bytes,
        original_parts={tag: c["keys"] for tag, c in sorted(commits.items())},
        original_pending_excluded=pending, retained_keys=a.OLD_KEYS, missing_parts=missing, full_keys=a.FULL_KEYS,
        approved_windows=approved, approved_caps={str(n): caps[n] for n in sorted(owners)},
        prepared_index_range=index["accepted_range"], frozen_B_summary=b_context["summary"],
        a_plan_sample_keys=plan["independent_sample"]["keys"],
        audited_binary_opens=dict(a.READ_BODY), denied=a.DENIED, peak_rss_bytes=a.peak(),
        completed_local=datetime.now().astimezone().isoformat(), formal_credit_delta=0))
    print(f"Verified {a.OLD_KEYS} retained keys in {len(live)} native commits and {len(approved)} approved cache groups")


if __name__ == "__main__":
    sys.addaudithook(a.audit)
    run()

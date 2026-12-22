"""Read-only admission and existing-artifact inventory for daily6 50/2023."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True
from adopt49 import HERE, S, TASK, ledger_tools, output, require

FOLLOW = S.FOLLOW
PARALLEL = S.PARALLEL
OLD_QUEUE = S.GOAL / "daily6_future318_continuation_v2"
REGISTRY = S.PIPE / "scheduler_v2"
FUTURE = HERE / "50_2023/run_001"
PROJECTION = S.FROZEN / FOLLOW / "execution_v1"


def survey(rows):
    direct = [r for r in rows if S.owned_native(r["task"]).is_dir()]
    paths = subprocess.check_output(
        ["rg", "--files", "-g", "RESULT_READY.json", "-g", "!**/daily6/wave1/**",
         "-g", "!**/daily6/wave2/**", "-g", "!**/.venv*/**", str(S.BOARD), str(PARALLEL)], text=True)
    targets = {r["task"]: r["keys"] for r in rows}
    counts = {"scanned_ready": 0, "daily6_real_manifest": 0, "CHNR_delta_manifest": 0,
              "already_formally_booked_manifest": 0}
    matching, partial = [], []
    for name in sorted(paths.splitlines()):
        body = S.read(name)
        counts["scanned_ready"] += 1
        if body.get("origin") != "REAL" or body.get("version") != "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1":
            continue
        counts["daily6_real_manifest"] += 1
        scope = body["scope"]
        token = f"other39-daily6.{scope['bucket']:02d}.{scope['year']}"
        if "other6_CHNR_execution" in name:
            counts["CHNR_delta_manifest"] += 1
            continue
        if token not in targets:
            counts["already_formally_booked_manifest"] += 1
            continue
        row = dict(task=token, keys=body["keys"], receipt=S.pin(Path(name)))
        (matching if body["keys"] == targets[token] else partial).append(row)
    return counts | dict(complete_unbooked_manifests=matching, partial_unbooked_manifests=partial,
                         unbooked_native_directories=[r["task"] for r in direct],
                         quote_or_factor_payload_decoded=False)


def process_receipts():
    observation = S.lock_snapshot()
    evidence = {}
    relevant = {
        "PRICE265": [PARALLEL / "technical/wave6/RESULT.json",
                     PARALLEL / "technical/wave6/LOCK_HANDOFF_READBACK.json"],
        "MONTH61": [PARALLEL / "monthly/wave8/month61.29.2018/VERIFIED.json",
                     PARALLEL / "monthly/wave8/ACTIVITY.jsonl"],
        "FISCAL162": [PARALLEL / "fiscal/wave10/RESULT.json",
                       PARALLEL / "fiscal/wave10/run-001/admission.json",
                       PARALLEL / "fiscal/wave10/run-001/compute.identity.json",
                       PARALLEL / "fiscal/wave10/run-001/compute.exit.json",
                       PARALLEL / "fiscal/wave10/run-001/check.exit.json",
                       PARALLEL / "fiscal/wave10/queue_wait.log"],
    }
    for family, paths in relevant.items():
        evidence[family] = {path.name: S.pin(path) if path.is_file() else None for path in paths}
    return observation | {"predecessor_files": evidence, "claimed_lock": False}


def original_policy_probe():
    template = S.owned_native(TASK)
    policy_path = template / "policy.json"
    config_path = template / "config.json"
    policy = S.read(policy_path)
    config = S.read(config_path)
    sys.path.insert(0, str(REGISTRY))
    from contracts import ContractError, compile_policy, match_entry
    _, _, _, whitelist = compile_policy(policy)
    probe = []
    for role, argument, klass in (("compute", "command", "resource_class"),
                                   ("check", "check_command", "check_resource_class")):
        task, = config["tasks"]
        limits = config["resource_limits"]["classes"][task[klass]]
        command = task[argument]
        match_entry(whitelist, role, command, task["cwd"], limits, task["timeout_seconds"])
        prospective = command[:3] + [str(FUTURE / "entry.py"), role, str(FUTURE / "outputs/real_first")]
        try:
            match_entry(whitelist, role, prospective, str(FUTURE), limits, task["timeout_seconds"])
        except ContractError as exc:
            require(str(exc) == f"UNREGISTERED_OR_AMBIGUOUS_{role.upper()}_ARGV",
                    "UNEXPECTED_ORIGINAL_WHITELIST_RESULT")
            probe.append(dict(role=role, requested_argv=prospective, admitted=False, rejection=str(exc)))
        else:
            probe.append(dict(role=role, requested_argv=prospective, admitted=True, rejection=None))
    return dict(existing_registry=S.pin(policy_path), existing_config=S.pin(config_path),
                original_compiler=S.pin(REGISTRY / "contracts.py"), existing_scope_control_passed=[TASK],
                new_scope_probe=probe)


def approved_native_plan(config_path, policy_path):
    """Once the controller supplies reviewed files, run the genuine non-writing plan."""
    config, policy = config_path.resolve(), policy_path.resolve()
    require(config.parent == policy.parent == FUTURE, "EXACT_50_2023_ISOLATED_PATH_REQUIRED")
    body, registry = S.read(config), S.read(policy)
    task, = body["tasks"]
    require(task["id"] == FOLLOW and task["cwd"] == str(FUTURE) and not task["dependencies"]
            and task["outputs"] == [str(FUTURE / "outputs/real_first")]
            and registry["state_dir"] == str(FUTURE / "state")
            and registry["output_roots"] == [str(FUTURE / "outputs")] and not registry.get("reuse_roots"),
            "EXACT_ONE_TASK_ISOLATED_POLICY_REQUIRED")
    for role, attribute in (("compute", "command"), ("check", "check_command")):
        require(task[attribute] == [str(S.PROJECT / ".venv-qlib/bin/python"), "-B", "-u",
                                   str(FUTURE / "entry.py"), role, str(FUTURE / "outputs/real_first")],
                "EXACT_ROLE_ENTRY_REQUIRED")
    command = [str(S.PROJECT / ".venv-qlib/bin/python"), "-B", "-u", str(REGISTRY / "pipeline.py"),
               "--config", str(config), "--policy", str(policy), "plan"]
    execution = subprocess.run(command, cwd=FUTURE, text=True, capture_output=True)
    report = dict(command=command, native_exit=execution.returncode, stdout=execution.stdout,
                  stderr=execution.stderr, scope=FOLLOW, inputs=[S.pin(config), S.pin(policy)])
    trial = Path(mkdtemp(prefix="native-plan-", dir=HERE))
    output(trial / "PLAN_RUN.json", report)
    require(execution.returncode == 0 and json.loads(execution.stdout)["dry_run"], "NATIVE_PLAN_NOT_ADMITTED")
    print(json.dumps(S.pin(trial / "PLAN_RUN.json"), ensure_ascii=False))


def admission():
    original = ledger_tools()
    raw = original.S.snapshot(S.CTL)["raw"]
    planned = S.read(S.FROZEN / "ALL_SCOPE_READY.json")["records"]
    rows = [json.loads(line) for line in raw[original.L.EVENTS].splitlines()]
    booked = [e for e in rows if e.get("event") == S.EVENT]
    accepted = {e["task_id"]: e for e in booked}
    axis = json.loads(raw[original.L.PROGRESS])[S.AXIS]
    require(len(accepted) == len(booked) == axis["accepted_bucket_years"]
            and sum(e["keys"] for e in booked) == axis["accepted_keys"],
            "CANONICAL_SLOT_TOTAL_MISMATCH")
    plan, = [r for r in planned if r["task"] == FOLLOW]
    prep = S.read(PROJECTION / "READY.json")
    operator_plan = S.read(prep["first_bucket_plan"]["path"])
    ready = dict(plan=prep["first_bucket_plan"], scope=plan["scope"], keys=plan["keys"], bucket=plan["bucket"])
    require(FOLLOW not in accepted and not S.owned_native(FOLLOW).exists() and not FUTURE.exists(),
            "ACTIVE_OR_PREVIOUSLY_CLAIMED_50_2023")
    require(operator_plan["output_keys"] == 72444 and operator_plan["exact_candidate_frame_count"] == 1437
            and len(operator_plan["parts"]) == 12 and operator_plan["version"] ==
            "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1", "EXACT_FROZEN_50_2023_AXES")
    short_proof = S.validate_input(ready, hash_cache=True)
    independent_stage = S.load("wave2_frozen_oracle_binding", S.FROZEN / "oracle_job.py")
    materialize, _ = independent_stage.bind(PROJECTION)
    _, _, samples, frames = materialize.preflight()
    require(samples["sample_count"] == 72 and
            sum(len(r["windows"]) for r in frames["observations"].values()) == 1437,
            "ORIGINAL_ORACLE_METADATA_PREFLIGHT_DRIFT")
    queue = S.read(OLD_QUEUE / "QUEUE.json")["tasks"]
    progress = S.read(OLD_QUEUE / "PROGRESS.json")
    first, second = queue[len(progress):len(progress) + 2]
    require(first == TASK and second == FOLLOW and progress[-1]["task"] in accepted,
            "ORIGINAL_QUEUE_ORDER_DRIFT")
    previous = accepted.get(TASK)
    native = process_receipts()
    registry = original_policy_probe()
    files = dict(ready=S.pin(PROJECTION / "READY.json"), frozen_plan=prep["first_bucket_plan"],
                 fixed_samples=prep["sample_plan"], frozen_projection_release=S.pin(PROJECTION / "PROJECTION_SCOPE.json"),
                 native_projection_binding=S.pin(S.FROZEN / "oracle_job.py"),
                 ordinary_native_builder=S.pin(S.FROZEN / "build_ordinary_production_v1.py"),
                 producer=S.pin(S.PIPE / "other39_production/run.py"), comparison=S.pin(S.PIPE / "other39_production/check.py"),
                 scheduler=S.pin(REGISTRY / "pipeline.py"), old_queue=S.pin(OLD_QUEUE / "QUEUE.json"),
                 old_queue_progress=S.pin(OLD_QUEUE / "PROGRESS.json"))
    requires = [
        "OBSERVE_49_2023_FORMAL_EVENT_OR_CONTROLLER_ORDER_DISPOSITION",
        "OBSERVE_MONTH61_AND_FISCAL162_REAL_COMPLETION_AND_SHARED_HANDOFF",
        "CONTROLLER_REGISTER_EXACT_ISOLATED_COMPUTE_AND_CHECK_UNDER_ORIGINAL_POLICY",
        "RECHECK_FORMAL_DUPLICATES_AND_ACQUIRE_SAME_HEAVY_FLOCK_WITHOUT_QUEUE_JUMP",
    ]
    return dict(status="ADMITTED_INPUTS_EXECUTION_HELD", scope=FOLLOW, interpretation="calculation_correctness_only",
                snapshot=datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
                original_order=[first, second], last_original_progress=progress[-1]["task"],
                previous_formal_entry=previous, previous_provenance_route=previous.get("provenance_route") if previous else None,
                current_formal_counts=axis,
                all_unbooked_output_inventory=survey([r for r in planned if r["task"] not in accepted]),
                frozen_files=files, read_only_input_proof=short_proof, native_oracle_metadata_preflight=True,
                registry=registry, lock=native, remaining_requirements=requires,
                proposed_scope=dict(root=str(FUTURE), output=str(FUTURE / "outputs/real_first"),
                                    state=str(FUTURE / "state"), prepared_parts=operator_plan["parts"],
                                    original_budget=operator_plan["caps"]),
                launch_attempted=False, heavy_lock_acquired=False, oracle_projection_run=False,
                data_exports=0, formal_writes=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preflight", "native-plan"))
    parser.add_argument("--config", type=Path)
    parser.add_argument("--policy", type=Path)
    args = parser.parse_args()
    if args.mode == "native-plan":
        require(args.config is not None and args.policy is not None, "EXACT_REVIEWED_CONFIG_AND_POLICY_REQUIRED")
        approved_native_plan(args.config, args.policy)
        return
    report = HERE / "PREFLIGHT_50_2023.json"
    if report.exists():
        report = Path(mkdtemp(prefix="preflight-", dir=HERE)) / report.name
    output(report, admission())
    print(json.dumps(S.pin(report), ensure_ascii=False))


if __name__ == "__main__":
    main()

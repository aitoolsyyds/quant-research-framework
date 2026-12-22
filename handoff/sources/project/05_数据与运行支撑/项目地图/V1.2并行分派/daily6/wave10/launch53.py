"""Run the exact 53/2023 daily6 candidate under a controller-provided descriptor."""
import argparse
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType, SimpleNamespace

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave9")))
import preflight53 as Q

D, W, S, R = Q.D, Q.W, Q.S, Q.R
TASK, BOARD, FROZEN = Q.TASK, Q.BOARD, Q.FROZEN
FISCAL = S.PARALLEL / "fiscal/wave12"
MATERIAL = HERE / "START_CANDIDATE.json"
RESULT = HERE / "NATIVE_RESULT.json"
STAGING = HERE.with_name("wave9") / "NEXT_NATIVE_CALL_VERIFIED.json"
OUT = BOARD/"outputs/real_first"
require = D.require


def scope(function, bindings):
    return FunctionType(function.__code__, function.__globals__ | bindings, function.__name__,
                        function.__defaults__, function.__closure__)


def atomic_bytes(path, data):
    scope(D.atomic_bytes, {"HERE": HERE, "RUN": BOARD})(path, data)


def atomic_json(path, body):
    scope(D.atomic_same, {"atomic_bytes": atomic_bytes})(path, body)


def prospective_binding():
    plan_replay = S.read(STAGING)
    original = W.checked(plan_replay["authoritative_preflight"])
    assert plan_replay["actual_native_exit"] == 0 and plan_replay["native_plan"]["dry_run"]
    one, = plan_replay["native_plan"]["tasks"]
    require(original["task"] == TASK == one["id"] and original["expected_real_board"] == str(BOARD)
            and one["resume_policy"] == "fresh_only", "DAILY53_WAVE9_SCOPE")
    frozen = original["input"]
    formal = Q.scope_from_formal()
    require(formal["formal_52"] == original["official_at_end"]["formal_52"]
            and formal["current_earliest"] == TASK, "DAILY53_ORIGINAL_QUEUE_HANDOFF")
    ready = S.read(FROZEN/"READY.json")
    plan = W.checked(ready["first_bucket_plan"])
    refs = plan["controls"] + list(plan["code"].values()) + list(plan["source_bindings"].values())
    refs += [plan[name] for name in ("calendar", "qual_commit", "qual_index", "qual_npz", "census", "native_index")]
    all_inputs = {ref["path"]: ref for ref in refs + plan["parts"]}
    require(len(all_inputs) == 31 == frozen["checked_input"]["verified_references"]
            and len(plan["parts"]) == 12 and plan["parts"] == frozen["parts"]
            and frozen["checked_input"]["verified_prepared_parquet_hashes"] == 12
            and frozen["keys"] == 74466 and frozen["samples"] == 72, "DAILY53_FROZEN_PERMISSION")
    S.verify_pins([*refs, *frozen["frozen_references"]])
    require(all(Path(pin["path"]).stat().st_size == pin["bytes"] for pin in plan["parts"]), "DAILY53_CACHE_SIZE_DRIFT")
    # The installed worker is the same inherited-FD runtime that actually executed 52.
    pair = S.read(D.PAIR_PATH)
    installed = pair["installed_version"]
    require(S.read(D.FINAL)["scheduler"] == installed["scheduler"], "DAILY53_PRODUCTION_RUNTIME_SOURCE")
    S.verify_pins([installed[key] for key in ("entry", "manifest", "scheduler")])
    return dict(status="CANDIDATE_AWAITING_CONTROLLER_SLOT", scope=TASK, board=str(BOARD), output=str(OUT),
                native_state=str(BOARD/"state"), private_scheduler_lock=str(BOARD/"state/scheduler.lock"),
                original_queue=formal["frozen_queue"], formal_52=formal["formal_52"]["evidence"],
                acceptance_52=original["prior_formal_native_binding"], wave9_preflight=plan_replay["authoritative_preflight"],
                wave9_native_replay=S.pin(STAGING), input_refs=list(all_inputs.values()), exact_inputs=frozen["frozen_references"],
                cache=frozen["parts"], caps=frozen["caps"], keys=frozen["keys"], B_samples=frozen["samples"],
                recovery_source=S.pin(Path(D.__file__)), original_prepare_source=S.pin(HERE.parent/"wave3/run50.py"),
                launcher=S.pin(Path(__file__).resolve()), installed=installed,
                shared_lock_path=str(R.LOCK), reserved_fiscal_scope="fiscal162.201802.201803",
                allowed_pre_start_effects="control_only", formal_write_authorized=False)


def claim_owner(owner, record):
    """Atomically publish an owner marker with the directory, with no replacement."""
    require(owner.resolve() == owner and (owner == BOARD or owner.is_relative_to(HERE)), "UNAPPROVED_BOARD_OWNER")
    if owner.exists():
        require((owner/"OWNER.json").is_file() and S.read(owner/"OWNER.json") == record, "FOREIGN_BOARD_OWNER_RETAINED")
        return
    stage = Path(mkdtemp(prefix=".daily53-owner-", dir=owner.parent))
    marker = stage/"OWNER.json"
    with marker.open("x") as stream:
        json.dump(record, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    deploy = S.PARALLEL/"monthly/wave14/deploy.py"
    sys.path.insert(0, str(deploy.parent))
    try:
        publish = S.load("daily53_verified_nonreplacement_publish", deploy).publish_directory
        publish(stage, owner)
    finally:
        sys.path.remove(str(deploy.parent))


def checked_slot(path, sha, bound):
    """Validate the controller and ordered predecessors before inspecting the inherited lease."""
    pin = S.pin(path)
    data = W.checked(pin)
    require(pin["sha256"] == sha and data["issuer_chat"] == D.COORDINATOR
            and data["scope"] == TASK and data["status"] == "RELEASED_FOR_THIS_SCOPE"
            and data["staging"] == S.pin(MATERIAL) and data["board"] == str(BOARD)
            and data["controller_pid"] == os.getppid(), "EXACT_DAILY53_CONTROLLER_ORDER_REQUIRED")
    require(D.previous_observer.exact_pid(os.getppid(), data["controller_identity"]), "CONTROLLER_SESSION_DRIFT")
    now = datetime.fromisoformat(R.now())
    require(datetime.fromisoformat(data["start_at"]) <= now < datetime.fromisoformat(data["end_at"]),
            "DAILY53_CONTROLLER_SLOT_NOT_CURRENT")
    require(data["shared_lock"]["path"] == bound["shared_lock_path"], "ORIGINAL_LOCK_PATH_REQUIRED")
    return pin, data


def checked_predecessors(slot):
    items = slot["predecessors"]
    scope_ids = [item["scope"] for item in items]
    require(len(scope_ids) == len(set(scope_ids)) and "fiscal162.201802.201803" in scope_ids,
            "FISCAL_HANDOFF_REQUIRED")
    for item in items:
        terminal = W.checked(item["verified_terminal_and_release"])
        require(not D.previous_observer.exact_pid(item["pid"], item["identity"]), "PREDECESSOR_STILL_LIVE")
        if item["scope"] == "fiscal162.201802.201803":
            require(item["verified_terminal_and_release"] == S.pin(FISCAL/"observer/FINAL_VERIFICATION.json")
                    and terminal["scope"] == item["scope"]
                    and terminal["status"] == "PASS_NATIVE_TERMINAL_AND_READONLY_VERIFICATION"
                    and terminal["this_attempt_released_shared_lock"] and terminal["lock"] == slot["shared_lock"]
                    and terminal["parent_identity"]["pid"] == item["pid"]
                    and terminal["parent_identity"]["identity"] == item["identity"]
                    and terminal["keys"] == 754596 and terminal["prespecified_differences"] == 0,
                    "EXACT_FISCAL_TERMINAL_AND_RELEASE_REQUIRED")
            phase_paths = {phase: FISCAL/"run-001"/f"{phase}.exit.json" for phase in ("compute", "check")}
            for phase, path in phase_paths.items():
                phase_terminal = terminal["native"][phase]
                result = S.read(path)
                require(phase_terminal["wait"] == S.pin(path) and phase_terminal["pid"] == result["pid"]
                        and result["exit_code"] == 0 and result["source"] == "OWN_SUBPROCESS_WAIT",
                        "EXACT_FISCAL_OWN_SUBPROCESS_WAIT_REQUIRED")
    return items


def board_runner():
    runner = scope(D.board_runner, {"HERE": HERE, "RUN": BOARD, "H": SimpleNamespace(TASK=TASK, FROZEN=FROZEN),
                                   "atomic_same": atomic_json})()
    runner.KEYS, runner.SAMPLES = 74466, 72
    runner.formal_readback = Q.scope_from_formal
    return runner


def materialize_controls(runner, bound, fd):
    plan = S.read(FROZEN/"READY.json")["first_bucket_plan"]
    atomic_bytes(BOARD/"entry.py", runner.exact_entry(plan).encode())
    policy = BOARD/"policy.json"
    atomic_json(policy, runner.make_registry())
    early = BOARD/"config.control-plan.json"
    atomic_json(early, runner.configure(bound["exact_inputs"]))
    early_code, early_log, _ = D.durable_phase(runner, runner.native_phase, "control_plan",
        runner.command(early, policy, "plan"), timeout=60)
    early_task, = S.read(early_log)["tasks"]
    require(early_code == 0 and early_task["id"] == TASK and early_task["resume_policy"] == "fresh_only",
            "ORIGINAL_BOARD_CONTROL_PLAN_DENIED")
    original = scope(D.run_original_prepare, {"__file__": __file__, "atomic_bytes": atomic_bytes})
    return original(runner, S.pin(policy), fd), policy


def replay_scheduler_exit(runner, argv):
    root = runner.RUN
    base = root/"native"
    launch, terminal = base/"scheduler.launch.json", base/"scheduler.exit.json"
    log = base/"scheduler.log"
    if not any(path.exists() for path in (launch, terminal, log, root/"state", root/"outputs", runner.OUTPUT)):
        return None
    require(launch.is_file() and terminal.is_file() and log.is_file(),
            "PRODUCTION_OWNER_UNSETTLED_RETAIN_NO_DUPLICATE")
    first = S.read(launch)["argv"]
    allowed = list(argv)
    idx = allowed.index("--production-lease-fd") + 1
    require(len(first) == len(allowed) and first[idx].isdecimal(), "PRODUCTION_ORIGINAL_ARGV_INVALID")
    allowed[idx] = first[idx]
    require(allowed == first, "PRODUCTION_ORIGINAL_ARGV_DRIFT")
    return D.durable_phase(runner, runner.native_phase, "scheduler", allowed)[2]


def recorded_scheduler(runner, argv, fd):
    prior = replay_scheduler_exit(runner, argv)
    if prior:
        return prior
    code, _, terminal = D.durable_phase(runner, runner.native_phase, "scheduler", argv, lease=fd, timeout=14460)
    require(code == 0, f"PRODUCTION_NATIVE_EXIT_{code}_RETAIN_NO_DUPLICATE")
    return terminal


def run(args):
    binding = W.checked(S.pin(MATERIAL))
    require(binding == prospective_binding(), "EXACT_DAILY53_CANDIDATE_DRIFT")
    slot_ref, slot = checked_slot(args.slot, args.slot_sha256, binding)
    predecessors = checked_predecessors(slot)
    with (HERE/"launch-owner.lock").open("a+b") as local:
        fcntl.flock(local, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(checked_slot(args.slot, args.slot_sha256, binding) == (slot_ref, slot)
                and checked_predecessors(slot) == predecessors, "QUEUE_HANDOFF_CHANGED")
        fd = args.production_lease_fd
        actual = os.fstat(fd)
        require(fd >= 3 and (actual.st_dev, actual.st_ino) == (slot["shared_lock"]["device"], slot["shared_lock"]["inode"]),
                "EXACT_INHERITED_SHARED_LOCK_REQUIRED")
        holders = {int(pid) for pid in R.process_snapshot()["openers"]}
        require(os.getppid() in holders and not {item["pid"] for item in predecessors}.intersection(holders),
                "CONTROLLER_OR_PREDECESSOR_LOCK_STATE_CHANGED")
        guard = D.verify_inherited_fd(binding["installed"], fd, R.LOCK, BOARD/"state")
        require(guard.returncode == 0 and guard.stdout.strip() == str(fd), "PRODUCTION_LEASE_IS_NOT_INHERITED_HELD_DESCRIPTOR")
        version = subprocess.run(D.runtime_readback_argv(binding["installed"]), capture_output=True, text=True, timeout=20)
        require(version.returncode == 0, "VERSIONED_RUNTIME_DRIFT")
        resources = S.load("daily53_runtime_capacity", S.PIPE/"scheduler_v2/processes.py")
        cap = binding["caps"]
        require(resources.memory_available() >= cap["rss_bytes"]
                and shutil.disk_usage(BOARD.parent).free >= cap["min_free_disk_bytes"] + cap["output_bytes"],
                "DAILY53_RESOURCE_ADMISSION")
        formal = Q.scope_from_formal()
        require(formal["current_earliest"] == TASK and formal["formal_52"], "DAILY53_ORIGINAL_FORMAL_ORDER_CHANGED")
        for ref in binding["input_refs"]:
            S.match(ref)
        claim_owner(BOARD, dict(scope=TASK, binding=S.pin(MATERIAL), output=str(OUT)))
        require(all(path.resolve() == path for path in (BOARD/"oracle", BOARD/"native", BOARD/"state", BOARD/"outputs", OUT)),
                "DAILY53_PHYSICAL_BOARD_PATH_DRIFT")
        admission = HERE/f"ADMISSION_{os.getpid()}.json"
        atomic_json(admission, dict(at=R.now(), pid=os.getpid(), fd=fd, task=TASK, slot=slot_ref,
            identity=D.previous_observer.pid_tools.process_identity(os.getpid()),
            device=actual.st_dev, inode=actual.st_ino, predecessors=predecessors, official=formal))
        runner = board_runner()
        config, policy = BOARD/"config.json", BOARD/"policy.json"
        scheduler = scope(D.installed_argv, {"RUN": BOARD})
        argv = scheduler(binding, config, "run", fd, R.LOCK)
        prior = replay_scheduler_exit(runner, argv)
        if prior is None:
            config, policy = materialize_controls(runner, binding, fd)
            candidate_plan = scheduler(binding, config, "plan")
            code, log, _ = D.durable_phase(runner, runner.native_phase, "installed_final_plan", candidate_plan, timeout=60)
            installed = S.read(log)
            require(code == 0 and installed["dry_run"] and installed["tasks"] == S.read(BOARD/"native/production_plan.log")["tasks"],
                    "ORIGINAL_AND_INSTALLED_FINAL_PLAN_DISAGREE")
            require(checked_slot(args.slot, args.slot_sha256, binding) == (slot_ref, slot), "SLOT_EXPIRED_BEFORE_SCHEDULER")
        terminal = recorded_scheduler(runner, argv, fd)
        # The original result reader validates both native phases including the actual independent B receipt.
        verified = runner.verified_result(config, terminal, admission)
        if RESULT.exists():
            current = S.read(RESULT)
            for field in ("scope_id", "receipt", "ready", "partitions", "native", "scheduler_exit", "structure", "independent_comparison"):
                require(current[field] == verified[field], "EARLIER_PRODUCTION_RESULT_DRIFT")
        else:
            atomic_json(RESULT, verified)
        print(json.dumps(S.pin(RESULT), ensure_ascii=False))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    modes = cli.add_subparsers(dest="action", required=True)
    modes.add_parser("verify")
    child = modes.add_parser("oracle")
    child.add_argument("phase", choices=("projection", "expected"))
    child.add_argument("fd", type=int)
    launch = modes.add_parser("run-inherited")
    launch.add_argument("--slot", type=Path, required=True)
    launch.add_argument("--slot-sha256", required=True)
    launch.add_argument("--production-lease-fd", type=int, required=True)
    args = cli.parse_args()
    if args.action == "verify":
        proof = prospective_binding()
        atomic_json(MATERIAL, proof)
        print(json.dumps(S.pin(MATERIAL), ensure_ascii=False))
    elif args.action == "oracle":
        dispatcher = scope(D.oracle, {"HERE": HERE, "H": SimpleNamespace(TASK=TASK), "board_runner": board_runner})
        dispatcher(args.phase, args.fd)
    else:
        try:
            run(args)
        except Exception as error:
            path = HERE/f"REFUSAL_OR_FAILURE_{os.getpid()}.json"
            atomic_json(path, dict(at=R.now(), scope=TASK, error=str(error), slot=str(args.slot),
                scheduler_started_receipt=(S.pin(BOARD/"native/scheduler.launch.json")
                                           if (BOARD/"native/scheduler.launch.json").is_file() else None),
                settled_production_result=RESULT.exists(), preserved_board=str(BOARD), formal_written=False))
            print(json.dumps(S.pin(path), ensure_ascii=False), file=sys.stderr)
            raise


if __name__ == "__main__":
    main()

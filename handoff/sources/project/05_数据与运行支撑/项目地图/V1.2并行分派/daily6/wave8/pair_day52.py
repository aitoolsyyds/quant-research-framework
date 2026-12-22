"""Finish the already registered Daily52 Board plan under the coordinator's inherited lease."""
import argparse
from datetime import datetime
import fcntl
import inspect
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import NamedTemporaryFile

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave7")))
import handoff52 as H
import observe_reattach as previous_observer

W, S = H.W, H.S
RUN = H.BOARD_OWNER
PAIR_PATH = S.PARALLEL / "monthly/wave16/PAIR_CONFIGURATION.json"
PAIR_FAILURE = PAIR_PATH.with_name("SYNTHETIC_PAIR_FAILURE.json")
REGISTRATION = HERE.with_name("wave7") / "BOARD_CONTROL_REGISTRATION.json"
TECH = S.PARALLEL / "technical/wave8"
CROSS = S.PARALLEL / "cross26/wave6"
COORDINATOR = "REF_REDACTED"
FINAL = HERE / "FINAL_BOARD_PLAN.json"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def atomic_bytes(path, data):
    """Publish a faithful document once and allow an exact readback on retry."""
    require(path.resolve() == path and (path.is_relative_to(HERE) or path.is_relative_to(RUN)),
            "DAILY52_ATOMIC_PATH_OUTSIDE_EXACT_OWNER")
    if path.exists():
        require(path.read_bytes() == data, f"EXISTING_ARTIFACT_CHANGED {path}")
        return
    with NamedTemporaryFile(dir=path.parent, prefix=".daily52-tmp-") as temp:
        temp.write(data)
        temp.flush()
        os.fsync(temp.fileno())
        os.link(temp.name, path)


def atomic_same(path, body):
    atomic_bytes(path, (json.dumps(body, ensure_ascii=False, indent=2) + "\n").encode())


def bind():
    registration = S.read(REGISTRATION)
    proof, frozen = registration["proof"], registration["frozen"]
    pair = S.read(PAIR_PATH)
    daily, monthly = (pair["frozen_pair"][role] for role in ("daily", "monthly"))
    require(frozen["task"] == daily["scope"] == H.TASK and frozen["keys"] == 71598 and frozen["samples"] == 72
            and daily["registration"] == S.pin(REGISTRATION) and proof["owner"] == daily["board"] == str(RUN)
            and RUN.resolve() == RUN and RUN.is_relative_to(S.BOARD), "DAILY52_EXACT_JOINED_BOARD_OWNER")
    require(proof["exact_policy"] == daily["policy"] and proof["config"] == daily["raw_control_plan"]
            and proof["dry_runs"]["exact_registry"]["native_exit"] == 0
            and proof["dry_runs"]["legacy_registry"]["native_exit"] == 2, "DAILY52_ORIGINAL_REGISTRY_PRECHECK")
    require(monthly["scope"] == "month61.33.2013" and Path(monthly["path"]).is_relative_to(PAIR_PATH.parent)
            and not any(Path(monthly[field]).is_relative_to(RUN) for field in ("state", "outputs"))
            and Path(daily["native_state"]) == RUN/"state"
            and Path(daily["expected_outputs"]) == RUN/"outputs/real_first"
            and Path(daily["private_lock"]) == RUN/"state/scheduler.lock"
            and pair["inheritance"]["controller_pass_fds_same_open_description_to_both"]
            and pair["inheritance"]["exact_existing_lock_path"] == str(H.R.LOCK),
            "PAIR_SHARED_AND_PRIVATE_BOUNDARY")
    S.verify_pins([proof[k] for k in ("entry", "exact_policy", "config")])
    S.verify_pins(frozen["frozen_references"] + list(frozen["source_programs"].values()))
    plan = W.checked(S.read(H.FROZEN/"READY.json")["first_bucket_plan"])
    refs = plan["controls"] + list(plan["code"].values()) + list(plan["source_bindings"].values())
    refs += [plan[k] for k in ("calendar", "qual_commit", "qual_index", "qual_npz", "census", "native_index")]
    refs += plan["parts"]
    input_refs = {ref["path"]: ref for ref in refs}
    require(len(input_refs) == frozen["permissions"]["verified_references"] == 31
            and frozen["cache"] == plan["parts"] and len(plan["parts"]) == 12
            and frozen["permissions"]["verified_prepared_parquet_hashes"] == 12
            and plan["exact_candidate_frame_count"] == 1423, "DAILY52_FROZEN_31_REFERENCES")
    market_paths = {ref["path"] for ref in plan["parts"]}
    for path, ref in input_refs.items():
        if path in market_paths:
            require(Path(path).stat().st_size == ref["bytes"], "PINNED_PREPARED_CACHE_LENGTH_DRIFT")
        else:
            S.match(ref)
    installed = pair["installed_version"]
    S.verify_pins([installed[k] for k in ("entry", "manifest", "scheduler")])
    control = W.checked(proof["config"])["tasks"][0]
    require(control["id"] == H.TASK and control["max_attempts"] == 1
            and control["resume_policy"] == "fresh_only", "DAILY52_FRESH_ONLY_SCOPE")
    return dict(registration=registration, pair=pair, installed=installed, refs=list(input_refs.values()),
                cache_refs=plan["parts"], caps=plan["caps"], prepared_bytes=plan["logical_encoded_bytes"])


def installed_argv(bound, config, command, fd=None, lock_path=None):
    argv = [H.R.PYTHON, "-B", "-u", bound["installed"]["scheduler"]["path"], "--config", str(config),
            "--policy", str(RUN/"policy.json"), command]
    if fd is not None:
        require(command in ("run", "resume") and fd >= 3 and lock_path == H.R.LOCK, "DAILY52_INSTALLED_LEASE_ARGS")
        argv += ["--production-lease-fd", str(fd), "--production-lease-path", str(lock_path)]
    return argv


def runtime_readback_argv(installed):
    return [H.R.PYTHON, "-I", "-B", installed["entry"]["path"], "verify-runtime",
            "--manifest-sha256", installed["manifest"]["sha256"], "--path-sha256", installed["path_binding_sha256"]]


def verify_inherited_fd(installed, fd, path, private_root):
    source = (
        "import pathlib,sys; sys.path.insert(0,sys.argv[1]); "
        "from pipeline import inherited_production_lease; "
        "print(inherited_production_lease(int(sys.argv[2]),pathlib.Path(sys.argv[3]),pathlib.Path(sys.argv[4])))"
    )
    return subprocess.run([H.R.PYTHON, "-I", "-B", "-c", source,
                           str(Path(installed["scheduler"]["path"]).parent), str(fd), str(path), str(private_root)],
                          pass_fds=(fd,), capture_output=True, text=True, timeout=20, check=False)


def gate(slot_path, digest, fd):
    """Only the controller with the live pair slot may dispatch the real phases."""
    ref = S.pin(slot_path)
    slot = W.checked(ref)
    require(ref["sha256"] == digest and slot["issuer_chat"] == COORDINATOR
            and slot["decision"] == "PREPARE_DAILY52_AND_RUN_EXISTING_PAIR"
            and slot["tasks"] == ["other39-daily6.52.2023", "month61.33.2013"]
            and slot["daily_board"] == str(RUN) and slot["pair_configuration"] == S.pin(PAIR_PATH)
            and slot["controller_pid"] == os.getppid(), "CONTROLLER_PAIR_SLOT_REQUIRED")
    require(previous_observer.exact_pid(os.getppid(), slot["controller_identity"]), "PAIR_CONTROLLER_SESSION_DRIFT")
    now = datetime.fromisoformat(H.R.now())
    require(datetime.fromisoformat(slot["start_at"]) <= now < datetime.fromisoformat(slot["end_at"]),
            "PAIR_SLOT_NOT_CURRENT")
    tech_ref = S.pin(TECH/"EXECUTION_RESULT.json")
    cross_ref = S.pin(CROSS/"NATIVE_RESULT.json")
    tech, cross = map(W.checked, (tech_ref, cross_ref))
    lease = H.R.LOCK.stat()
    require(fd >= 3 and (os.fstat(fd).st_dev, os.fstat(fd).st_ino) == (lease.st_dev, lease.st_ino),
            "PAIR_INHERITED_PRODUCTION_FD_REQUIRED")
    require(tech["native"] == 192451 and tech["terminal_supervisor"]["exit_code"] == 0
            and tech["new_structurally_checked_keys"] == 79632 and tech["former_lease_released"]
            and W.same_ident(tech["actual_acquisition"], lease), "TECH192451_NATIVE_TERMINAL_AND_RELEASE_REQUIRED")
    exit_ref = tech["evidence"]["parent_exit"]
    require(W.checked(exit_ref) == tech["terminal_supervisor"]
            and tech["terminal_supervisor"]["source"] == "OWN_SUBPROCESS_WAIT", "TECH192451_OWN_NATIVE_WAIT")
    require(cross["task"] == "cross26.00.2016.segment.032_040"
            and cross["status"] == "BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATES_PASSED"
            and (cross["checked_keys"], cross["fixed_state_samples"]) == (15808, 21),
            "CROSS032_040_NATIVE_TERMINAL_REQUIRED")
    acquired, released = map(W.checked, (cross["acquisition"], cross["leaving"]))
    require(W.same_ident(acquired, lease) and W.same_ident(released, lease)
            and acquired["pid"] == released["pid"] and W.same_ident(cross["lock_after"], lease),
            "CROSS032_040_ORIGINAL_LOCK_RELEASE")
    native = [W.checked(cross[f"{phase}_exit"]) for phase in ("compute", "check")]
    require(all(item["native_exit"] == 0 and item["source"] == "OWN_SUBPROCESS_WAIT" for item in native),
            "CROSS032_040_OWN_NATIVE_WAITS")
    openers = {int(pid) for pid in H.R.process_snapshot()["openers"]}
    predecessors = {tech["terminal_supervisor"]["pid"], acquired["pid"], *(n["pid"] for n in native)}
    require(os.getppid() in openers and not predecessors.intersection(openers),
            "ORIGINAL_PREDECESSOR_STILL_HOLDS_PRODUCTION_LOCK")
    return dict(slot=ref, technology=tech_ref, cross26=cross_ref, device=lease.st_dev, inode=lease.st_ino)


def durable_phase(runner, original, name, argv, **options):
    """Resume after completed native waits. Ambiguous or failed attempts remain pinned."""
    folder = runner.RUN / "native"
    terminal, launch, log = (folder / f"{name}.{suffix}" for suffix in ("exit.json", "launch.json", "log"))
    require(all(p.resolve() == p for p in (launch, log, terminal)), f"NATIVE_STAGE_OWNER_PATH_DRIFT {name}")
    if not any(p.exists() for p in (launch, log, terminal)):
        return original(name, argv, **options)
    require(launch.exists() and log.exists() and terminal.exists(),
            f"UNSETTLED_NATIVE_PHASE_PRESERVED {name}")
    entry, end = S.read(launch), S.read(terminal)
    stored = entry["argv"]
    exact = (stored[:-1] == argv[:-1] and stored[-1].isdecimal() and argv[-1].isdecimal()
             if name in ("projection", "expected") else stored == argv)
    require(exact and end["native_wait"] and end["pid"] == entry["pid"]
            and end["launch"] == S.pin(launch) and end["log"] == S.pin(log),
            f"NATIVE_PHASE_RECEIPT_DRIFT {name}")
    require(end["native_exit"] == 0 and end["reason"] is None, f"FAILED_NATIVE_PHASE_PRESERVED {name}")
    return 0, log, terminal


def board_runner():
    runner = S.load("daily52_wave8_scoped_original", HERE.parent/"wave3/run50.py")
    runner.HERE, runner.RUN, runner.ORACLE = HERE, RUN, RUN/"oracle"
    runner.OUTPUT, runner.TASK, runner.KEYS, runner.SAMPLES = RUN/"outputs/real_first", H.TASK, 71598, 72
    runner.PREP = H.FROZEN
    runner.write = atomic_same
    return runner


def run_original_prepare(runner, policy, fd):
    source = inspect.getsource(runner.prepare_native_config)
    replacements = {
        "ORACLE.mkdir()": "ORACLE.mkdir(exist_ok=True)",
        '(ORACLE / "READY.json").write_bytes((PREP / "READY.json").read_bytes())':
            'copy_ready(ORACLE / "READY.json", PREP / "READY.json")',
    }
    for old, new in replacements.items():
        require(source.count(old) == 1, "ORIGINAL_PREPARE_RESUME_BINDING_DRIFT")
        source = source.replace(old, new)

    def copy_ready(path, source_path):
        atomic_bytes(path, source_path.read_bytes())

    original = runner.native_phase
    namespace = vars(runner) | {"__file__": __file__, "copy_ready": copy_ready,
                               "native_phase": lambda name, argv, **opts: durable_phase(runner, original, name, argv, **opts)}
    exec(compile(source, str(Path(runner.__file__)) + ":settled_stage_readback", "exec"), namespace)
    return namespace["prepare_native_config"]({"exact_policy": policy}, fd)


def oracle(phase, fd):
    runner = board_runner()
    receipt = S.read(HERE / f"ADMISSION_{os.getppid()}.json")
    require(receipt["pid"] == os.getppid() and receipt["fd"] == fd and receipt["task"] == H.TASK
            and previous_observer.exact_pid(receipt["pid"], receipt["identity"]), "ORACLE_EXACT_PREPARE_PARENT")
    require(runner.same_lock(fd) == {k: receipt[k] for k in ("device", "inode")}, "ORACLE_LEASE_IDENTITY")
    binding = S.load("daily52_frozen_original_oracle", S.FROZEN/"oracle_job.py")
    projection, expected = binding.bind(runner.ORACLE)
    base = runner.ORACLE
    if phase == "projection":
        result = projection.materialize(S.pin(runner.PREP/"PROJECTION_SCOPE.json"), base/"PROJECTION.json")
    else:
        require(phase == "expected", "UNKNOWN_ORACLE_PHASE")
        result = expected.calculate(S.pin(base/"PROJECTION.json"), S.pin(base/"EXPECTED_SCOPE.json"), base/"EXPECTED_CANDIDATE.json")
    print(json.dumps(result, ensure_ascii=False))


def prepare(args):
    bound = bind()
    admitted = gate(args.slot, args.slot_sha256, args.production_lease_fd)
    fd = args.production_lease_fd
    with (HERE/"prepare-owner.lock").open("a+b") as private:
        fcntl.flock(private, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(gate(args.slot, args.slot_sha256, fd) == admitted, "PAIR_HANDOFF_CHANGED")
        require(not (RUN/"state").exists() and not (RUN/"outputs").exists(),
                "DAILY52_FRESH_ONLY_PRODUCTION_OWNER_EXISTS_RETAIN_ARTIFACTS")
        require((RUN/"oracle").resolve() == RUN/"oracle" and (RUN/"native").resolve() == RUN/"native",
                "DAILY52_PREPARATION_PATH_DRIFT")
        official = H.assess(H.raw_formal(), S.pin(W.CANDIDATE))
        require(official["state"] == "FORMAL_CONTINUATION_READY", "DAILY52_FORMAL_SCOPE_CHANGED")
        caps = W.checked(bound["pair"]["host_resources"])["monthly_and_daily_declared_simultaneous_compute_cap"]
        resources = S.load("daily52_original_resource_probe", S.PIPE/"scheduler_v2/processes.py")
        require(resources.memory_available() >= caps["group_rss_bytes"]
                and shutil.disk_usage(RUN).free >= caps["required_shared_reserve_bytes"] + caps["product_cap_bytes"],
                "PAIR_LIVE_RESOURCE_ADMISSION")
        runner = board_runner()
        runtime = subprocess.run(runtime_readback_argv(bound["installed"]), text=True, capture_output=True, timeout=20)
        require(runtime.returncode == 0 and not json.loads(runtime.stdout)["real_task_started"],
                "PAIR_INSTALLED_RUNTIME_VERIFICATION_FAILED")
        guard = verify_inherited_fd(bound["installed"], fd, H.R.LOCK, RUN/"state")
        require(guard.returncode == 0 and guard.stdout.strip() == str(fd), "INSTALLED_INHERITED_LEASE_REFUSED")
        require(runner.same_lock(fd) == {k: admitted[k] for k in ("device", "inode")}, "PAIR_LEASE_DRIFT")
        receipt_path = HERE / f"ADMISSION_{os.getpid()}.json"
        atomic_same(receipt_path, dict(at=H.R.now(), pid=os.getpid(), fd=fd, task=H.TASK,
            identity=previous_observer.pid_tools.process_identity(os.getpid()), formal=official,
            source_registration=S.pin(REGISTRATION), **admitted))
        try:
            config = run_original_prepare(runner, bound["registration"]["proof"]["exact_policy"], fd)
            argv = installed_argv(bound, config, "plan")
            status, log, terminal = durable_phase(runner, runner.native_phase, "installed_final_plan", argv, timeout=60)
            plan = S.read(log)
            require(status == 0 and plan["dry_run"] and plan["tasks"] == S.read(RUN/"native/production_plan.log")["tasks"],
                    "INSTALLED_FINAL_PLAN_DIFFERS_FROM_ORIGINAL")
            task, = plan["tasks"]
            require(task["id"] == H.TASK and task["resume_policy"] == "fresh_only", "FINAL_PLAN_SCOPE_DRIFT")
            control = dict(task=H.TASK, identity=task["identity"], config=S.pin(config), policy=S.pin(RUN/"policy.json"),
                           native_plan=S.pin(log), native_exit=S.pin(terminal), board=str(RUN),
                           native_preparation={phase: runner.finished_phase(phase) for phase in (
                               "projection", "expected", "producer_preflight", "production_plan")},
                           runs_production=False, scheduler=bound["installed"]["scheduler"])
            atomic_same(FINAL, control)
        except Exception as exc:
            atomic_same(HERE/f"FAILURE_{os.getpid()}.json", dict(at=H.R.now(), task=H.TASK, error=str(exc),
                admission=S.pin(receipt_path), native_files=sorted(p.name for p in (RUN/"native").iterdir()),
                production_launched=False, retained_for_review=True))
            raise
        print(json.dumps(control | {"inherited_scheduler_argv": installed_argv(bound, config, "run", fd, H.R.LOCK)},
                         ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    modes.add_parser("verify")
    production = modes.add_parser("prepare")
    production.add_argument("--slot", type=Path, required=True)
    production.add_argument("--slot-sha256", required=True)
    production.add_argument("--production-lease-fd", type=int, required=True)
    child = modes.add_parser("oracle")
    child.add_argument("phase", choices=("projection", "expected"))
    child.add_argument("fd", type=int)
    args = parser.parse_args()
    if args.action == "verify":
        bound = bind()
        print(json.dumps(dict(task=H.TASK, board=str(RUN), verified_reference_count=len(bound["refs"]),
            cache_bodies_reread=0, private_state=str(RUN/"state"), support=bound["installed"],
            prospective_plan_argv=installed_argv(bound, RUN/"config.json", "plan"),
            prepared_bytes=bound["prepared_bytes"], caps=bound["caps"], real_lock_opened=False), ensure_ascii=False, indent=2))
    elif args.action == "prepare":
        try:
            prepare(args)
        except (KeyError, OSError, ValueError, BlockingIOError, subprocess.TimeoutExpired) as exc:
            receipt = HERE/f"REFUSAL_{os.getpid()}.json"
            atomic_same(receipt, dict(at=H.R.now(), task=H.TASK, error=str(exc),
                slot_path=str(args.slot), plan_success_published=FINAL.exists(), production_launched=False))
            print(json.dumps(S.pin(receipt), ensure_ascii=False), file=sys.stderr)
            raise
    else:
        oracle(args.phase, args.fd)


if __name__ == "__main__":
    main()

"""Exercise inherited native parameters and settled/failed prepare recovery using synthetic files."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

import pair_day52 as D

S = D.S


def refusal(operation, reason):
    try:
        operation()
    except ValueError as error:
        assert str(error).startswith(reason), str(error)
        return str(error)
    raise AssertionError(f"Synthetic operation accepted {reason}")


def launch_record(root, label, argv):
    run = subprocess.run(argv, cwd=root, capture_output=True, text=True, timeout=25, check=False)
    path = root / f"{label}.json"
    D.atomic_same(path, dict(argv=argv, actual_code=run.returncode, stdout=run.stdout, stderr=run.stderr))
    return run, S.pin(path)


def rehearsal(bound, root):
    lease = root/"synthetic-production.lock"
    other = root/"synthetic-wrong.lock"
    private_root = root/"separate-private-state"
    runner = D.board_runner()
    runner.RUN = root/"synthetic-native"
    runner.RUN.mkdir()
    runner.PYTHON = str(S.PROJECT/".venv-qlib/bin/python")
    original = runner.native_phase
    source = "import os,sys; print('synthetic inherited fd',os.fstat(int(sys.argv[1])).st_ino)"
    installed = bound["installed"]
    with lease.open("x+b") as shared, other.open("x+b") as wrong:
        fd = shared.fileno()
        unlocked = D.verify_inherited_fd(installed, fd, lease, private_root)
        assert unlocked.returncode != 0 and "PRODUCTION_LEASE_WAS_NOT_HELD" in unlocked.stderr
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        good = D.verify_inherited_fd(installed, fd, lease, private_root)
        alien = D.verify_inherited_fd(installed, wrong.fileno(), lease, private_root)
        assert good.returncode == 0 and good.stdout.strip() == str(fd)
        assert alien.returncode != 0 and "PRODUCTION_LEASE_FILE_IDENTITY" in alien.stderr
        argv = [runner.PYTHON, "-B", "-c", source, str(fd)]
        code, log, terminal = D.durable_phase(runner, original, "projection", argv, lease=fd, timeout=10)
        assert code == 0 and str(lease.stat().st_ino) in log.read_text()
        saved = S.pin(terminal)
    def do_not_spawn(*args, **kwargs):
        raise AssertionError("settled synthetic phase must retain native receipt")

    with lease.open("rb") as reopened:
        fcntl.flock(reopened, fcntl.LOCK_EX | fcntl.LOCK_NB)
        duplicate_fd = os.dup(reopened.fileno())
        try:
            replay = D.durable_phase(runner, do_not_spawn, "projection", argv[:-1] + [str(duplicate_fd)], lease=duplicate_fd)
        finally:
            os.close(duplicate_fd)
        assert replay[0] == 0 and S.pin(replay[2]) == saved
        missing_exit = runner.RUN/"native/expected.launch.json"
        D.atomic_same(missing_exit, {"synthetic_boundary": "launch-only fixture modeling death before a native wait"})
        no_exit = refusal(lambda: D.durable_phase(runner, do_not_spawn, "expected", argv), "UNSETTLED_NATIVE_PHASE_PRESERVED")
        failed = [runner.PYTHON, "-B", "-c", "raise SystemExit(13)"]
        code, _, fail_exit = D.durable_phase(runner, original, "synthetic_control_failure", failed, timeout=10)
        assert code == 13
        failure_pin = S.pin(fail_exit)
        failure = refusal(lambda: D.durable_phase(runner, do_not_spawn, "synthetic_control_failure", failed),
                          "FAILED_NATIVE_PHASE_PRESERVED")
        assert S.pin(fail_exit) == failure_pin
    frozen = root/"frozen.json"
    D.atomic_same(frozen, {"same": True})
    ref = S.pin(frozen)
    D.atomic_same(frozen, {"same": True})
    drift = refusal(lambda: D.atomic_same(frozen, {"same": False}), "EXISTING_ARTIFACT_CHANGED")
    assert S.pin(frozen) == ref
    return dict(only_synthetic_locks=True, tested_installed_guard=dict(held=good.returncode,
                wrong_fd=alien.returncode, unlocked_fd=unlocked.returncode),
                actual_native_first=saved, replay_spawned=0, unknown_attempt=no_exit,
                actual_failed_native=failure_pin, retry_refused=failure, mismatched_artifact=drift)


def pair_readback():
    evidence = S.read(D.PAIR_FAILURE)
    assert evidence["status"] == "PASS_SYNTHETIC_PER_LANE_FAILURE_CONTRACT"
    assert not evidence["real_lock_touched"] and not evidence["real_payload_opened"] and not evidence["formal_write"]
    month, daily = (evidence["scenarios"][name] for name in ("month", "daily"))
    for failed, test in (("month", month), ("daily", daily)):
        assert test["sibling"]["unchanged"] is True
        assert test["first_parent_exits"][failed] != 0 and test["sibling"]["compute"]["native_exit"] == 0
        assert test["sibling"]["check"]["native_exit"] == 0
    assert month["exit"] == 0 and daily["fresh_only_after_resume"]["new_compute_spawned"] is False
    return dict(source=S.pin(D.PAIR_FAILURE), monthly_signal_exit=month["failed_initial_native_exit"]["native_exit"],
                monthly_checkpoint_recovery_exit=month["exit"], daily_failed_native_exit=daily["failed_initial_native_exit"]["native_exit"],
                daily_fresh_only_retry_exit=daily["exit"], daily_duplicate_compute=0, sibling_evidence_unchanged=True)


def main():
    bound = D.bind()
    root = Path(mkdtemp(prefix="synthetic-daily52-", dir=D.HERE))
    runtime = D.runtime_readback_argv(bound["installed"])
    run, runtime_exit = launch_record(root, "runtime", runtime)
    assert run.returncode == 0
    raw_control = D.RUN/"config.control-plan.json"
    argv = D.installed_argv(bound, raw_control, "plan")
    run, raw_exit = launch_record(root, "native-readonly-control-plan", argv)
    assert run.returncode == 0
    plan = json.loads(run.stdout)
    original = D.W.checked(bound["registration"]["proof"]["dry_runs"]["exact_registry"]["log"])
    assert plan["dry_run"] and plan["tasks"] == original["tasks"]
    no_slot = root/"NO_SLOT.json"
    run, refused = launch_record(root, "no-slot-no-real-lock", [D.H.R.PYTHON, "-B", str(D.HERE/"pair_day52.py"),
        "prepare", "--slot", str(no_slot), "--slot-sha256", "0"*64, "--production-lease-fd", "99"])
    assert run.returncode != 0 and "NO_SLOT.json" in run.stderr
    assert not (D.RUN/"state").exists() and not (D.RUN/"outputs").exists() and not (D.RUN/"oracle").exists()
    report = dict(status="PASS_DAILY52_SYNTHETIC_SETTLED_AND_PAIR_FD_BOUNDARY", runtime=runtime_exit,
                  control_plan=raw_exit, argument_refusal=refused, recovery=rehearsal(bound, root),
                  sibling_recovery_readback=pair_readback(), actual_production_started=False, real_lock_opened=False)
    out = D.HERE/"READONLY_AND_SYNTHETIC_VERIFICATION.json"
    if out.exists():
        out = root/out.name
    D.atomic_same(out, report)
    print(json.dumps(S.pin(out), ensure_ascii=False))


if __name__ == "__main__":
    main()

"""Exercise the launch owner's actual scheduler and wait paths with synthetic inputs."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
from tempfile import mkdtemp

import launch53 as L

S, R = L.S, L.R
TASK = "synthetic-daily-53-2023"
W13 = S.PARALLEL/"monthly/wave13"


def refused(callback, expected):
    try:
        callback()
    except ValueError as error:
        assert str(error).startswith(expected), str(error)
        return str(error)
    raise AssertionError(f"EXPECTED_SYNTHETIC_REFUSAL {expected}")


def set_json(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False, indent=2) + "\n")


def setup(root, case, bound):
    kit = S.load("daily53_original_synthetic_schedule", W13/"acceptance.py")
    kit.SCOPE = kit.SCOPE | {"daily": TASK}
    kit.configure(root, "inherited-pair", S.read(W13/"RELEASE.json"))
    owner = root/"daily"
    config, policy = owner/"config.json", owner/"policy.json"
    cfg = S.read(config)
    only, = cfg["tasks"]
    assert only["id"] == TASK and cfg["scope"]["origin"] == "SYNTHETIC"
    only.update(max_attempts=1, resume_policy="fresh_only")
    set_json(config, cfg)
    output = Path(only["outputs"][0])
    (owner/"outputs").rmdir()  # The fixture builder creates an empty directory before any native attempt.
    (owner/"FIXTURE_RELEASE").touch(exist_ok=False)
    adapter = owner/"synthetic_adapter.py"
    txt = adapter.read_text().replace("output.mkdir(exist_ok=True)", "output.mkdir(parents=True, exist_ok=True)")
    if case == "native_failure":
        anchor = '        exclusive_json(output/"computed_at.json",{"finished_ns":time.monotonic_ns()})'
        assert txt.count(anchor) == 1
        txt = txt.replace(anchor, '        exclusive_json(output/"PART.json",{"partial":True})\n        return 13\n' + anchor)
    adapter.write_text(txt)
    registry = S.read(policy)
    for entry in registry["entries"]:
        entry["pins"] = [S.pin(adapter) if Path(ref["path"]) == adapter else ref for ref in entry["pins"]]
    set_json(policy, registry)
    runner = L.board_runner()
    runner.RUN, runner.OUTPUT = owner, output
    return runner, config, policy, root/"synthetic-production.lock"


def native_boundary(root, case, bound):
    root.mkdir()
    runner, config, policy, lease = setup(root, case, bound)
    installed = bound["installed"]
    argv = [R.PYTHON, "-B", "-u", installed["scheduler"]["path"], "--config", str(config), "--policy", str(policy)]
    plan = subprocess.run(argv + ["plan"], capture_output=True, text=True, timeout=20, check=True)
    details = json.loads(plan.stdout)
    only, = details["tasks"]
    assert details["dry_run"] and only["id"] == TASK and only["resume_policy"] == "fresh_only"
    assert not (runner.RUN/"state").exists()
    with lease.open("rb") as shared:
        fcntl.flock(shared, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fd = shared.fileno()
        base = argv + ["run", "--production-lease-fd", str(fd), "--production-lease-path", str(lease)]
        checked = L.D.verify_inherited_fd(installed, fd, lease, runner.RUN/"state")
        assert checked.returncode == 0
        if case == "native_failure":
            failure = refused(lambda: L.recorded_scheduler(runner, base, fd), "PRODUCTION_NATIVE_EXIT_")
            exit_path = runner.RUN/"native/scheduler.exit.json"
            original = runner.RUN/"state/attempts"/TASK/"compute-001/exit.json"
            partial = runner.OUTPUT/"PART.json"
            assert S.read(original)["native_exit"] == 13 and S.read(exit_path)["native_exit"] == 1
            saved = [S.pin(p) for p in (original, exit_path, partial)]
            retry = refused(lambda: L.recorded_scheduler(runner, base, fd), "FAILED_NATIVE_PHASE_PRESERVED")
            assert [S.pin(p) for p in (original, exit_path, partial)] == saved
            assert sorted(p.name for p in original.parent.parent.iterdir()) == ["compute-001"]
            return dict(wrapper_actual_exit=failure, native_compute_exit=13, retained=saved, retry=retry,
                        duplicate_native_attempts=0, outputs_preserved=True)
        terminal = L.recorded_scheduler(runner, base, fd)
        attempts = runner.RUN/"state/attempts"/TASK
        phase_refs = {phase: S.pin(attempts/f"{phase}-001/exit.json") for phase in ("compute", "check")}
        assert all(L.W.checked(ref)["native_exit"] == 0 for ref in phase_refs.values())
        b = attempts/"check-001/receipt.json"
        assert S.read(b)["status"] == "passed" and S.read(b)["task_identity"] == only["identity"]
        fixed = S.pin(terminal)
        alias = os.dup(fd)
        try:
            resumed = list(base)
            resumed[resumed.index("--production-lease-fd")+1] = str(alias)
            assert S.pin(L.recorded_scheduler(runner, resumed, alias)) == fixed
        finally:
            os.close(alias)
        assert sorted(p.name for p in attempts.iterdir()) == ["check-001", "compute-001"]
        return dict(actual_scheduler_exit=0, native=phase_refs, B=S.pin(b), initial_scheduler=fixed,
                    reopened_replay_spawned=0, private_lock_isolated=(runner.RUN/"state/scheduler.lock").is_file())


def fixture_owner_and_uncertain(root):
    scratch = root/"allowed-owner"
    foreign = root/"foreign"
    foreign.mkdir()
    token = {"scope": TASK, "type": "SYNTHETIC"}
    bad = refused(lambda: L.claim_owner(foreign, token), "FOREIGN_BOARD_OWNER_RETAINED")
    assert list(foreign.iterdir()) == []
    L.claim_owner(scratch, token)
    pinned = S.pin(scratch/"OWNER.json")
    L.claim_owner(scratch, token)
    assert S.pin(scratch/"OWNER.json") == pinned
    runner = L.board_runner()
    runner.RUN, runner.OUTPUT = scratch, scratch/"outputs/synthetic"
    (scratch/"native").mkdir()
    uncertain = scratch/"native/scheduler.launch.json"
    L.atomic_json(uncertain, {"fixture":"synthetic_missing_native_exit"})
    saved = S.pin(uncertain)
    held = refused(lambda: L.replay_scheduler_exit(runner, []), "PRODUCTION_OWNER_UNSETTLED_RETAIN_NO_DUPLICATE")
    assert S.pin(uncertain) == saved and not (scratch/"state").exists()
    return dict(nonreplacement_owned=pinned, empty_foreign_retained=bad, interrupted_launch_retained=held)


def main():
    bound = S.read(L.MATERIAL)
    assert bound == L.prospective_binding() and not L.BOARD.exists()
    root = Path(mkdtemp(prefix="only-synthetic-daily53-", dir=L.HERE))
    result = dict(status="PASS_DAILY53_SAME_SHAPE_NATIVE_CALCULATION_AND_B_LIFECYCLE",
        binding=S.pin(L.MATERIAL), success=native_boundary(root/"success","success",bound),
        failed=native_boundary(root/"failure","native_failure",bound),
        owner=fixture_owner_and_uncertain(root), market_scope_read=False, real_lock_used=False, real_board_created=False)
    assert not L.BOARD.exists()
    out = L.HERE/"SYNTHETIC_NATIVE_RECOVERY.json"
    if out.exists():
        out = root/out.name
    L.atomic_json(out,result)
    print(json.dumps(S.pin(out),ensure_ascii=False))


if __name__ == "__main__":
    main()

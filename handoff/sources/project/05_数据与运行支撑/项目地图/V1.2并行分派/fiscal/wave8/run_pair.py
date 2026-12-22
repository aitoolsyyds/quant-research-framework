"""Run the admitted June/July FISCAL162 pair outside the stopped source scheduler."""
from functools import cache
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

HOME = Path(__file__).resolve().parent
WAVE5 = HOME.parent / "wave5"
sys.path.insert(0, str(WAVE5))
import isolated_pair as prior

A = prior.audit
prior.context = cache(prior.context)  # Install the versioned context once per process.
from processes import memory_available

SCOPE = A.JUN
PERIODS = ["201706", "201707"]
EXCLUDED = (A.APR, A.EXCLUDED)
WAVE5_PLAN_SHA = "737c9c00adba7777abcda3a1f46f671e107a658b71105e22e971212a5642262a"
STAGING = HOME / "STAGING.json"
RUN = HOME / "run-001"
OUT = RUN / "output"
CODE = Path(__file__).resolve()


def live_admission(plan, captured):
    context, official, august = A.official_context((SCOPE,))
    v3 = A.GOAL / "fiscal_future56_post_candidate_v3"
    sys.path.insert(0, str(v3))
    from post import mixed, T
    assert Path(sys.modules["post"].__file__).resolve() == v3 / "post.py"
    records = mixed.accepted_records(T, context["base"], official)
    assert set(records) == set(EXCLUDED) and records[A.EXCLUDED] == august
    current = A.scheduler_capture()
    assert not current["paused"] and current["generation"] == captured["original_pause_generation"]
    assert {id_ for id_, row in current["tasks"].items() if row["state"] in {"checking", "running"}} == {A.APR, SCOPE}
    for id_ in (A.APR, SCOPE):
        assert current["tasks"][id_] == captured["active_scope_cache"][id_]["row"]
        assert current["tasks"][id_]["identity"] == context["base"]["nodes"][id_]["identity"]
    assert current["tasks"][A.EXCLUDED] == captured["original_exclusion_row"]
    owner = captured["original_owner"]
    assert tuple(A.process_identity(owner["pid"]) or ()) == (owner["pgid"], owner["start_identity"])
    for lane in captured["active_scope_cache"].values():
        old = lane["worker"]
        assert tuple(A.process_identity(old["pid"]) or ()) == (old["pgid"], old["start_identity"])
    members = A.ps_members({54806, 67237, 67240})
    assert set(members) == {54806, 67237, 67240, 67250, 67253}
    assert all(members[pid]["os_state"].startswith("T") for pid in (54806, 67237, 67240))
    assert all(members[pid]["os_state"].startswith("Z") for pid in (67250, 67253))
    assert {str(k): v for k, v in members.items()} == captured["observed_process_members"]
    old = captured["active_scope_cache"][SCOPE]
    for ref in [old["audit_log"], old["producer_attempt"], *old["launch_files"]]:
        A.checked(ref)
    original_out = Path(old["output_directory"])
    assert old["old_phase_exit"] is None and old["bucket_commits"] == 0 and old["stable_output"] is False
    assert not any(original_out.glob("period=*/bucket=*/commit.json"))
    assert not (original_out / "result.json").exists()
    assert prior.historical_terminal(SCOPE, captured) == {"native_exit": None, "exit_observed": False}
    return dict(formal_months=len(official["official"]), formal_keys=sum(official["official"].values()),
                excluded={k: v["recovery"]["independent_recovery_identity"] for k, v in records.items()},
                formal_index=A.pin(A.CTL / T.L.INDEX), current_scheduler_pause_setting=current["paused"],
                task_identity=current["tasks"][SCOPE]["identity"], old_june_row_state=current["tasks"][SCOPE]["state"],
                old_june_native_exit=None, old_june_commits=0, old_june_ledger=old["audit_log"],
                old_process_states={str(k): v for k, v in members.items()}, old_live_scheduler_writes=False)


def stage():
    plan, captured = prior.verify_plan(SCOPE, WAVE5_PLAN_SHA)
    ref, policy, factory = prior.context()
    _, old, _, _, _, frozen = factory(policy, PERIODS, execution=True)
    allowed = frozen["calculation_plan"]
    expected = plan["routes"][SCOPE]
    calendar = {p: {"decision_at": allowed["months"][p]["decision_at"],
                    "keys": allowed["months"][p]["total_keys"]} for p in PERIODS}
    assert ref == plan["policy"]
    assert calendar == expected["calendar"] and allowed["month_keys"] == expected["expected_keys"] == 755892
    assert {p: expected["expectations"][p]["ready"] for p in PERIODS} == frozen["independent_ready"]
    prepared = allowed["prepared"]
    assert len(prepared) == len({p["path"] for p in prepared}) == expected["prepared_objects"] == 709
    assert sum(p["bytes"] for p in prepared) == allowed["read_once_prepared_bytes"] == 350760923
    for item in prepared:
        p = Path(item["path"])
        assert p.is_relative_to(A.ROOT) and p.resolve() == p and p.stat().st_size == item["bytes"]
    source = live_admission(plan, captured)
    return dict(at=A.now(), scope=SCOPE, periods=PERIODS, wave5_plan=A.pin(prior.PLAN), implementation=A.pin(CODE),
                frozen_policy=ref, wrapper=A.pin(prior.VERSIONED / "versioned.py"), producer=plan["original_producer"],
                independent_adapter=plan["original_checker"], comparator=plan["original_comparator"],
                sqlite_writes=False, source_inputs=allowed["inputs"], prepared=prepared,
                numeric_sources={"compute_prepared_count":709, "compute_prepared_bytes":350760923,
                                 "original_inputs_allowed":0, "oracle_paths_check_only":expected["expectations"]},
                calendar=calendar, expected_keys=755892, expected_samples=5832, caps=old.CAPS,
                compute_target=str(OUT), stage_opened_prepared_numeric_bodies=False, live=source)


def admitted(sha):
    assert A.pin(STAGING)["sha256"] == sha
    saved = A.read(STAGING)
    current = stage()
    for k in current:
        if k not in {"at", "live"}:
            assert saved[k] == current[k], ("STAGED_COMPUTE_FIELD_MOVED", k)
    for k in ("task_identity", "excluded", "old_june_ledger", "old_process_states"):
        assert saved["live"][k] == current["live"][k], ("STAGED_LIVE_SCOPE_MOVED", k)
    return saved, current


def child(phase, lock_fd, sha):
    held, real = os.fstat(lock_fd), A.HEAVY.stat()
    assert (held.st_dev, held.st_ino) == (real.st_dev, real.st_ino)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    identity = A.process_identity(os.getpid())
    assert identity and identity[0] == os.getpgid(0)
    A.save(RUN / f"{phase}.identity.json", dict(at=A.now(), pid=os.getpid(), ppid=os.getppid(),
           pgid=identity[0], start_identity=identity[1], inherited_lock_device=held.st_dev,
           inherited_lock_inode=held.st_ino, staged_sha256=sha))
    admitted(sha)
    if phase == "compute":
        policy_pin, policy, _ = prior.context()
        # entry.fiscal_run is also the original non-CLI producer used for earlier isolated work.
        prior.ORIGINAL.fiscal_run(policy_pin, policy, SCOPE, OUT)
    elif phase == "check":
        plan, captured = prior.verify_plan(SCOPE, WAVE5_PLAN_SHA)
        prior.checked_result(SCOPE, RUN, captured, plan)
    else:
        raise ValueError(phase)


def launch(phase, shared, sha):
    env = {k: os.environ[k] for k in ("HOME", "USER", "LANG", "LC_ALL", "TZ") if k in os.environ}
    env.update(PATH="/usr/bin:/bin:/usr/sbin:/sbin", TMPDIR=str(RUN), PYTHONDONTWRITEBYTECODE="1")
    for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS",
                 "POLARS_MAX_THREADS", "MKL_NUM_THREADS", "ARROW_NUM_THREADS"):
        env[name] = "2"
    fd = shared.fileno()
    cmd = [str(A.PYTHON), "-B", "-u", str(CODE), "child", phase, str(fd), sha]
    started = A.now()
    with (RUN / f"{phase}.log").open("x") as log:
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                env=env, pass_fds=(fd,), start_new_session=True)
        identity = A.process_identity(proc.pid)
        lock_stat = os.fstat(fd)
        A.save(RUN / f"{phase}.launch.json", dict(at=started, pid=proc.pid, argv=cmd,
               argv_sha256=A.digest(cmd), observed_process_identity=identity,
               heavy_lock_device=lock_stat.st_dev, heavy_lock_inode=lock_stat.st_ino))
        print(f"{phase} PID {proc.pid} started on V1.2 heavy lock {lock_stat.st_ino}", flush=True)
        status = proc.wait()
    A.save(RUN / f"{phase}.exit.json", dict(at=A.now(), pid=proc.pid, exit_code=status, argv=cmd,
           argv_sha256=A.digest(cmd), launched=A.pin(RUN / f"{phase}.launch.json"),
           source="OWN_SUBPROCESS_WAIT", sqlite_written=False))
    print(f"{phase} PID {proc.pid} exited {status}", flush=True)
    return status


def run(sha):
    with A.HEAVY.open("rb") as shared:
        try:
            fcntl.flock(shared, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("V1.2 heavy lock busy; no work launched", file=sys.stderr)
            return 75
        locked = os.fstat(shared.fileno())
        assert (locked.st_dev, locked.st_ino) == (A.HEAVY.stat().st_dev, A.HEAVY.stat().st_ino)
        _, checked = admitted(sha)
        assert shutil.disk_usage(HOME).free >= checked["caps"]["disk_reserve_bytes"] + checked["caps"]["output_bytes"]
        mem = memory_available()
        assert mem >= checked["caps"]["rss_bytes"], ("INSUFFICIENT_AVAILABLE_MEMORY", mem)
        RUN.mkdir()
        A.save(RUN / "admission.json", dict(at=A.now(), code=A.pin(CODE), staged=A.pin(STAGING),
               lock_device=locked.st_dev, lock_inode=locked.st_ino, memory_available_bytes=mem, readback=checked["live"]))
        for phase in ("compute", "check"):
            code = launch(phase, shared, sha)
            if code:
                return 1
        A.save(RUN / "final_live_readback.json", admitted(sha)[1]["live"])
    return 0


if __name__ == "__main__":
    assert __debug__
    match sys.argv[1:]:
        case ["stage"]:
            A.save(STAGING, stage())
            print(json.dumps(A.pin(STAGING), ensure_ascii=False))
        case ["run", sha]:
            sys.exit(run(sha))
        case ["child", phase, fd, sha]:
            child(phase, int(fd), sha)
        case _:
            sys.exit("run_pair.py stage | run <STAGING_SHA>")

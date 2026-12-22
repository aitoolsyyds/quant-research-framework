"""Run one FISCAL162 pair with the adopted producer and independent comparator."""
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from datetime import datetime, timezone

WORK = Path(__file__).resolve().parent
PROJECT = WORK.parents[3]
FACTOR = PROJECT / "因子研究与量化选股"
ADAPTER = FACTOR / "本地自动流水线_2026-12-03/adapters"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
CTL = FACTOR / "中控/新中控接手_2026-12-01"
AUTHOR = ADAPTER / "author_rule_v2"
PYTHON = str(PROJECT / ".venv-qlib/bin/python")
PERIODS = ["201708", "201709"]
SCOPE = "fiscal162." + ".".join(PERIODS)
LOCK = WORK.parent / "v12-heavy.lock"
SHARED = ADAPTER.parent / "runtime/state"
RUN = WORK / SCOPE
OUT = RUN / "output"
POLICY_SHA = "3f205f095a032e9fe036693ce0b9821e14401f93bed82e41549eede1c8e930ee"
WRAPPER_SHA = "49c345bae2947d4aea9f7fdd6d3c1b2526ad1904d3b2043ba398282481d3d834"
INDEX = CTL / "自动财报162阶段验收索引_v1.json"
EXPECTED_KEYS = 755892


def now():
    return datetime.now(timezone.utc).isoformat()


def adapter():
    sys.path[:0] = [str(AUTHOR), str(ADAPTER)]
    import versioned

    original = versioned.original
    original.metadata(AUTHOR / "versioned.py", WRAPPER_SHA)
    policy_pin, policy = original.config(AUTHOR / "queue_adoption.json", POLICY_SHA, execution=True)
    context = versioned.install()
    return original, policy_pin, policy, context


def in_scope(original):
    index_pin, index = original.doc(INDEX)
    accepted = set(index["baseline_periods"])
    for pair in index["pairs"].values():
        accepted.update(pair["months"])
    assert not accepted.intersection(PERIODS)
    status_pin, status = original.doc(SHARED / "status.json")
    active = status["active_tasks"]
    assert SCOPE in status["pending_queue"] and all(row["id"] != SCOPE for row in active)
    assert not (ADAPTER / "runs" / SCOPE).exists()
    assert not (SHARED / "attempts" / SCOPE).exists()
    processes = subprocess.check_output(["/bin/ps", "-axo", "pid,ppid,state,rss,command"], text=True)
    target_processes = [line for line in processes.splitlines() if "/scheduler_v2/" in line and SCOPE in line]
    assert not target_processes
    fiscal_processes = [line.strip() for line in processes.splitlines() if "/scheduler_v2/" in line
                        and ("fiscal162." in line or "/fiscal_queue_v2/" in line)]
    with (SHARED / "scheduler.lock").open("rb") as shared:
        try:
            fcntl.flock(shared.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            shared_lease_held = True
        else:
            shared_lease_held = False
            fcntl.flock(shared.fileno(), fcntl.LOCK_UN)
    return dict(formal_index=index_pin, accepted_months=len(accepted),
                latest_formal_pair=list(index["pairs"])[-1], shared_status=status_pin,
                shared_lease_held=shared_lease_held, shared_active_tasks=active,
                observed_fiscal_processes=fiscal_processes, target_in_shared_queue=True,
                target_existing_output=False, target_existing_attempt=False)


def save(path, result):
    with path.open("x", encoding="utf-8") as destination:
        json.dump(result, destination, ensure_ascii=False, indent=2)
        destination.write("\n")


def preflight():
    original, pin, policy, context = adapter()
    history = in_scope(original)
    _, old, _, plans, _, frozen = context(policy, PERIODS, execution=True)
    plan = frozen["calculation_plan"]
    assert plan["month_keys"] == EXPECTED_KEYS
    assert plan["read_once_prepared_bytes"] == 350760923
    assert shutil.disk_usage(WORK).free >= old.CAPS["disk_reserve_bytes"] + old.CAPS["output_bytes"]
    approval_map = original.read_ref(policy["adapter_controls"]["author_rule_v2_expectations"])
    source_rule = approval_map["source_rule"]
    original.metadata(Path(source_rule["path"]), source_rule["sha256"])
    return dict(at=now(), phase="preflight", scope=SCOPE, policy=pin, history=history,
                wrapper=original.metadata(AUTHOR / "versioned.py", WRAPPER_SHA)[0],
                producer_adapter=original.metadata(ADAPTER / "entry.py")[0],
                independent_adapter=original.metadata(ADAPTER / "check_fiscal.py")[0],
                independent_core=policy["adapter_controls"]["fiscal_comparator"],
                frozen_d111_entry=frozen["frozen_d111_entry"],
                c119_acceptance=frozen["c119_acceptance"],
                author_rule_map=policy["adapter_controls"]["author_rule_v2_expectations"],
                author_rule_source=source_rule, impact_verification=approval_map["impact_verification"],
                expectations=frozen["independent_ready"], input_bindings=plan["inputs"],
                prepared_inputs=plan["prepared"], planned_keys=plan["month_keys"],
                month_keys={period: p["total_keys"] for period, p in plan["months"].items()},
                decision_at={period: p["decision_at"] for period, p in plans.items()},
                caps=old.CAPS)


def compute(original, policy_pin, policy):
    original.fiscal_run(policy_pin, policy, SCOPE, OUT)


def check(original, policy_pin, policy, context):
    import pyarrow as pa
    from check_fiscal import comparator, compare_month

    terminal_pin, terminal = original.doc(RUN / "compute.exit.json")
    _, attempt = original.doc(OUT / "attempt.json")
    assert terminal["exit_code"] == 0 and terminal["pid"] == attempt["pid"]
    ready_pin, ready = original.doc(OUT / "RESULT_READY.json")
    _, result = original.doc(ready["result"]["path"], ready["result"])
    assert ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK"
    assert ready["policy"] == policy_pin and ready["native_scope"] == SCOPE
    assert ready["effects"] is False and set(ready["commits"]) == set(PERIODS)
    assert ready["result"]["path"] == str(OUT / "result.json")
    assert result["prepared_objects"] == 709 and result["prepared_bytes"] == 350760923
    assert result["effects"] is False and set(result["months"]) == set(PERIODS)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    _, _, _, _, _, frozen = context(policy, PERIODS)
    kernel = comparator(policy)
    months = {}
    for period in PERIODS:
        readiness = ready["commits"][period]
        assert not readiness["pending"] and not readiness["uncommitted"]
        commits = {int(bucket): ref for bucket, ref in readiness["commits"].items()}
        months[period] = compare_month(kernel, period, OUT / f"period={period}",
                                       frozen["calculation_plan"]["months"][period],
                                       frozen["independent_ready"][period], commits)
    assert sum(row["keys"] for row in months.values()) == EXPECTED_KEYS
    save(RUN / "independent_comparison.json",
         dict(at=now(), scope=SCOPE, status="independent_check_passed", months=months,
              compute_exit=terminal_pin, producer_ready=ready_pin,
              comparator=policy["adapter_controls"]["fiscal_comparator"],
              expectations=frozen["independent_ready"], tolerance={"abs": 1e-12, "rel": 1e-12},
              all_keys_independent_arithmetic=False, strict_publication_PIT_verified=False,
              efficacy_authorized=False))


def child(phase, lock_fd):
    # An inherited descriptor refers to the parent's same locked open-file description.
    assert os.fstat(lock_fd).st_ino == LOCK.stat().st_ino
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    original, pin, policy, context = adapter()
    if phase == "compute":
        compute(original, pin, policy)
    else:
        check(original, pin, policy, context)


def run():
    # Open without truncating. Other workstreams hold the same inode through their children.
    with LOCK.open("a+") as shared_lock:
        try:
            fcntl.flock(shared_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("V1.2 heavy lock is held by another workstream", file=sys.stderr)
            return 75
        evidence = preflight()
        RUN.mkdir()
        save(RUN / "preflight.json", evidence)
        env = os.environ.copy()
        env.update({key: "2" for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS",
                                        "VECLIB_MAXIMUM_THREADS", "POLARS_MAX_THREADS")})
        env["TMPDIR"] = str(RUN)
        for phase in ("compute", "check"):
            cmd = [PYTHON, "-B", "-u", str(Path(__file__).resolve()), "child", phase,
                   str(shared_lock.fileno())]
            started = now()
            with (RUN / f"{phase}.log").open("x", encoding="utf-8") as log:
                process = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log,
                                           stderr=subprocess.STDOUT, env=env,
                                           pass_fds=(shared_lock.fileno(),))
                save(RUN / f"{phase}.launch.json",
                     dict(at=started, pid=process.pid, argv=cmd, heavy_lock_inode=os.fstat(
                         shared_lock.fileno()).st_ino))
                code = process.wait()
            save(RUN / f"{phase}.exit.json", dict(at=now(), pid=process.pid, exit_code=code, argv=cmd))
            print(f"{phase} PID {process.pid} exited {code}", flush=True)
            if code:
                return 1
    return 0


if __name__ == "__main__":
    assert __debug__, "run without Python optimization"
    match sys.argv[1:]:
        case ["preflight"]:
            print(json.dumps(preflight(), ensure_ascii=False, indent=2))
        case ["run"]:
            sys.exit(run())
        case ["child", phase, fd] if phase in {"compute", "check"}:
            child(phase, int(fd))
        case _:
            sys.exit("usage: run_pair.py {preflight,run}")

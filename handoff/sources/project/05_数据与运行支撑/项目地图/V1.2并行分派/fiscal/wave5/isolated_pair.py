"""Preflight or, on a later controller turn, run one exact isolated FISCAL162 pair."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import resource
import subprocess
import sys

import audit

W = audit.WORK
AUDIT = W / "LIVE_READBACK.json"
PLAN = W / "RECOVERY_PLAN.json"
ADAPTER = audit.PIPE / "adapters"
VERSIONED = ADAPTER / "author_rule_v2"
sys.path[:0] = [str(VERSIONED), str(ADAPTER)]
import versioned
import check_fiscal

ORIGINAL = versioned.original
POLICY = VERSIONED / "queue_adoption.json"
POLICY_SHA = "3f205f095a032e9fe036693ce0b9821e14401f93bed82e41549eede1c8e930ee"
WRAPPER_SHA = "49c345bae2947d4aea9f7fdd6d3c1b2526ad1904d3b2043ba398282481d3d834"


def context():
    assert audit.pin(VERSIONED / "versioned.py")["sha256"] == WRAPPER_SHA
    policy_ref, policy = ORIGINAL.config(POLICY, POLICY_SHA, execution=True)
    return policy_ref, policy, versioned.install()


def prepare():
    e = audit.read(AUDIT)
    audit.checked(e["config"])
    audit.checked(e["registry"])
    audit.official_context()
    policy_ref, policy, factory = context()
    routes = {}
    for scope in audit.TASKS:
        lane = e["active_scope_cache"][scope]
        assert lane["frozen_policy"] == policy_ref
        months = scope.split(".")[1:]
        _, _, _, _, _, frozen = factory(policy, months, execution=True)
        plan = frozen["calculation_plan"]
        assert plan["read_once_prepared_bytes"] == 350760923
        expectations = {}
        for period in months:
            ready = frozen["independent_ready"][period]
            body = audit.read(audit.checked(ready))
            month = body["months"][period]
            assert body["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2"
            assert month["keys"] == 2916 and month["decision_at"] == plan["months"][period]["decision_at"]
            payload = month["expected_rows"]
            audit.checked(payload)
            expectations[period] = {"ready": ready, "expected_rows": payload}
        count = 754596 if scope == audit.APR else 755892
        assert plan["month_keys"] == count
        routes[scope] = dict(
            scope=scope, phases=["check"] if scope == audit.APR else ["compute", "check"],
            expected_keys=count, prepared_objects=0 if scope == audit.APR else 709,
            independently_compared_samples=5832, expectations=expectations,
            calendar={p: {"decision_at": plan["months"][p]["decision_at"],
                          "keys": plan["months"][p]["total_keys"]} for p in months},
            historic_output_disposition=lane["required_followup"],
        )
    record = dict(
        at=audit.now(), live_source_evidence=audit.pin(AUDIT), policy=policy_ref,
        original_producer=audit.pin(ADAPTER / "entry.py"),
        original_comparator=policy["adapter_controls"]["fiscal_comparator"],
        original_checker=audit.pin(ADAPTER / "check_fiscal.py"),
        excluded_task=audit.EXCLUDED, routes=routes,
        supervisor=audit.pin(Path(__file__).resolve()), preflight_only=True,
        launched_production=False, launched_comparison=False, opened_prepared_numeric_body=False,
    )
    audit.save(PLAN, record)
    print(json.dumps({"plan": audit.pin(PLAN), "routes": {k: x["phases"] for k, x in routes.items()}}))


def run_root(scope):
    assert scope in audit.TASKS
    return W / "isolated_runs" / scope


def verify_plan(scope, accept_sha):
    assert audit.pin(PLAN)["sha256"] == accept_sha
    p = audit.read(PLAN)
    for key in ("live_source_evidence", "policy", "original_producer", "original_comparator",
                "original_checker", "supervisor"):
        audit.checked(p[key])
    for refs in p["routes"][scope]["expectations"].values():
        for ref in refs.values():
            audit.checked(ref)
    assert p["excluded_task"] == audit.EXCLUDED and scope in audit.TASKS
    return p, audit.read(AUDIT)


@contextmanager
def locked(path):
    with path.open("rb") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield stream.fileno()


def ensure_handoff(scope, captured):
    context, _, excluded = audit.official_context((scope,))
    base = context["base"]
    now = audit.scheduler_capture()
    assert now["paused"] and now["generation"] >= captured["original_pause_generation"] + 1, (
        "ORIGINAL_QUEUE_PAUSE_NOT_OBSERVED")
    assert not any(r["state"] in ("running", "checking") for r in now["tasks"].values()), (
        "ORIGINAL_NATIVE_ACTIVE_ROWS_REMAIN")
    for pid in (captured["original_owner"]["pid"],
                *(lanes["row"]["pid"] for lanes in captured["active_scope_cache"].values())):
        assert audit.process_identity(pid) is None, ("ORIGINAL_OWNER_OR_WORKER_REMAINS", pid)
    prior = now["tasks"][scope]
    saved = captured["active_scope_cache"][scope]["row"]
    assert prior["identity"] == saved["identity"] == base["nodes"][scope]["identity"]
    assert prior["state"] == "interrupted" and prior["phase"] == saved["phase"]
    for field in ("calculated", "compute_attempts", "check_attempts"):
        assert prior[field] == saved[field]
    assert prior["receipt"] is prior["result_identity"] is None
    missed = now["tasks"][audit.EXCLUDED]
    assert missed["identity"] == excluded["identity"] and missed["state"] == "blocked", (
        "FORMALLY_ACCEPTED_201708_09_NOT_EXCLUDED")
    assert missed["reason"] == audit.mixed.exclusion_reason(excluded)
    assert missed["compute_attempts"] == missed["check_attempts"] == 0
    assert missed["receipt"] is missed["result_identity"] is None
    return now


def historical_terminal(scope, captured):
    row = captured["active_scope_cache"][scope]["row"]
    path = audit.pipeline.attempt_directory(audit.LIVE, row) / "exit.json"
    if not path.exists():
        return {"native_exit": None, "exit_observed": False}
    terminal = audit.read(path)
    assert terminal["phase"] == row["phase"] and terminal["claim_token"] == row["claim_token"]
    assert terminal["supervisor_pid"] == row["pid"]
    return {"receipt": audit.pin(path), "native_exit": terminal["native_exit"],
            "exit_observed": terminal["native_exit"] is not None}


def checked_result(scope, run, captured, preflight):
    policy_ref, policy, factory = context()
    months = scope.split(".")[1:]
    _, _, _, _, _, frozen = factory(policy, months)
    if scope == audit.APR:
        old = captured["active_scope_cache"][scope]
        for part in [old["producer_attempt"], old["producer_result"], old["producer_ready"],
                     old["native_producer"]["exit"], *old["native_producer"]["proofs"].values()]:
            audit.checked(part)
        terminal = audit.read(Path(old["native_producer"]["exit"]["path"]))
        assert terminal["native_exit"] == terminal["supervisor_exit"] == 0
        out = Path(old["output_directory"])
        audit.checked(old["producer_attempt"])
        assert terminal["pid"] == audit.read(out / "attempt.json")["pid"]
    else:
        out = run / "output"
        terminal = audit.read(run / "compute.exit.json")
        assert terminal["exit_code"] == 0 and terminal["pid"] == audit.read(out / "attempt.json")["pid"]
    ready = audit.read(out / "RESULT_READY.json")
    result = audit.read(audit.checked(ready["result"]))
    assert ready["policy"] == policy_ref and ready["native_scope"] == scope
    assert ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK" and ready["effects"] is False
    assert result["prepared_objects"] == 709 and result["prepared_bytes"] == 350760923
    assert result["effects"] is False and set(ready["commits"]) == set(months)
    assert result["keys"] == preflight["routes"][scope]["expected_keys"]
    if scope == audit.APR:
        files = [ref for month in ready["commits"].values() for ref in month["commits"].values()]
        assert sorted(files, key=lambda ref: ref["path"]) == sorted(old["commit_pins"], key=lambda ref: ref["path"])
    import pyarrow as pa
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    kernel = check_fiscal.comparator(policy)
    comparisons = {}
    for p in months:
        member = ready["commits"][p]
        assert not member["pending"] and not member["uncommitted"]
        refs = {int(b): ref for b, ref in member["commits"].items()}
        r = check_fiscal.compare_month(kernel, p, out / f"period={p}",
                                       frozen["calculation_plan"]["months"][p],
                                       frozen["independent_ready"][p], refs)
        comparisons[p] = r
    assert sum(c["independent_cases"] for c in comparisons.values()) == 5832
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform != "darwin":
        rss *= 1024
    assert rss <= 2 * 2**30
    audit.save(run / "independent_comparison.json", dict(
        scope=scope, code=preflight["original_comparator"], policy=policy_ref, pid=os.getpid(),
        results=comparisons, expected=preflight["routes"][scope]["expectations"],
        ready=audit.pin(out / "RESULT_READY.json"), result=ready["result"],
        original_old_phase=historical_terminal(scope, captured), all_keys_independent_arithmetic=False,
        official_posted=False, peak_rss_bytes=rss,
    ))


def child(scope, phase, accept_sha, fds):
    for number, name in zip(fds, (audit.HEAVY, audit.LIVE / "scheduler.lock"), strict=True):
        info = os.fstat(number)
        actual = name.stat()
        assert (info.st_dev, info.st_ino) == (actual.st_dev, actual.st_ino)
        fcntl.flock(number, fcntl.LOCK_EX | fcntl.LOCK_NB)
    plan, captured = verify_plan(scope, accept_sha)
    ensure_handoff(scope, captured)
    assert phase in plan["routes"][scope]["phases"]
    run = run_root(scope)
    if phase == "compute":
        policy_ref, policy, _ = context()
        ORIGINAL.fiscal_run(policy_ref, policy, scope, run / "output")
    else:
        checked_result(scope, run, captured, plan)


def run(scope, accept_sha):
    plan, captured = verify_plan(scope, accept_sha)
    with locked(audit.HEAVY) as heavy, locked(audit.LIVE / "scheduler.lock") as guard:
        handoff = ensure_handoff(scope, captured)
        root = run_root(scope)
        root.parent.mkdir(exist_ok=True)
        root.mkdir()
        audit.save(root / "handoff_readback.json", {
            "plan": audit.pin(PLAN), "sqlite_paused": handoff["paused"],
            "phase": handoff["tasks"][scope]["phase"],
            "excluded_201708_09": handoff["tasks"][audit.EXCLUDED],
        })
        fd = (heavy, guard)
        env = os.environ | {"TMPDIR": str(root), "OPENBLAS_NUM_THREADS": "2", "OMP_NUM_THREADS": "2"}
        for phase in plan["routes"][scope]["phases"]:
            argv = [str(audit.PYTHON), "-B", "-u", str(Path(__file__).resolve()), "child",
                    scope, phase, accept_sha, *map(str, fd)]
            with (root / f"{phase}.log").open("x") as log:
                proc = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT,
                                        stdin=subprocess.DEVNULL, pass_fds=fd, env=env)
                audit.save(root / f"{phase}.launch.json", {
                    "at": audit.now(), "argv": argv, "pid": proc.pid,
                })
                code = proc.wait()
            audit.save(root / f"{phase}.exit.json", {
                "at": audit.now(), "source": "OWN_SUBPROCESS_WAIT", "pid": proc.pid, "exit_code": code,
            })
            if code != 0:
                return 1
    return 0


if __name__ == "__main__":
    assert __debug__
    match sys.argv[1:]:
        case ["plan"]:
            prepare()
        case ["controller-run", scope, sha] if scope in audit.TASKS:
            sys.exit(run(scope, sha))
        case ["child", scope, phase, sha, heavy, guard] if scope in audit.TASKS:
            child(scope, phase, sha, (int(heavy), int(guard)))
        case _:
            sys.exit("usage: isolated_pair.py plan | controller-run SCOPE PLAN_SHA")

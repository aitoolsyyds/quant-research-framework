"""Read-only D115 check of the already-produced April and May 2017 results."""
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

WORK = Path(__file__).resolve().parent
WAVE5 = WORK.parent / "wave5"
sys.path.insert(0, str(WAVE5))
import audit

SCOPE = audit.APR
MONTHS = ("201704", "201705")
FORMAL = WAVE5 / "LIVE_READBACK.json"
FORMAL_SHA = "158c524dbe20c908835411ce87ab90970592a05278ddb7c2771dde7c3424f1f1"
EXPECTED_PLAN = WAVE5 / "RECOVERY_PLAN.json"
EXPECTED_PLAN_SHA = "737c9c00adba7777abcda3a1f46f671e107a658b71105e22e971212a5642262a"
ADAPTER = audit.PIPE / "adapters"
VERSIONED = ADAPTER / "author_rule_v2"
POLICY = VERSIONED / "queue_adoption.json"
POLICY_SHA = "3f205f095a032e9fe036693ce0b9821e14401f93bed82e41549eede1c8e930ee"
WRAPPER_SHA = "49c345bae2947d4aea9f7fdd6d3c1b2526ad1904d3b2043ba398282481d3d834"
LOCAL = WORK / "comparison_state"
RESULT = WORK / "independent_comparison.json"
BINDING = WORK / "BINDING.json"
NO_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_CREAT | os.O_APPEND

sys.path[:0] = [str(VERSIONED), str(ADAPTER)]
import versioned
import check_fiscal
import pipeline
import state
from contracts import digest
from processes import group_rss, process_identity, spawn


def read_metadata(path, sha=None):
    ref = audit.pin(path)
    assert sha is None or ref["sha256"] == sha
    return audit.read(path), ref


def digest_json(obj):
    return sha256(json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def lsof_readonly(path):
    p = subprocess.run(["/usr/sbin/lsof", "-Fpf", str(path)], capture_output=True, text=True)
    assert p.returncode in (0, 1), p.stderr
    return sorted(int(row[1:]) for row in p.stdout.splitlines() if row.startswith("p"))


def paused_readback(captured):
    s = audit.scheduler_capture()
    assert s["owner"] == captured["original_owner"]
    cached = captured["active_scope_cache"]
    assert {k: r for k, r in s["tasks"].items() if r["state"] in {"running", "checking"}} == {
        k: item["row"] for k, item in cached.items()}
    assert s["tasks"][audit.EXCLUDED] == captured["original_exclusion_row"]
    assert s["generation"] == captured["original_pause_generation"]
    assert s["paused"] == captured["original_sqlite_paused"]
    owner = s["owner"]
    groups = {owner["pgid"], *(v["row"]["pgid"] for v in cached.values())}
    ps = audit.ps_members(groups)
    assert set(ps) == {int(k) for k in captured["observed_process_members"]}
    assert process_identity(owner["pid"]) == (owner["pgid"], owner["start_identity"])
    assert ps[owner["pid"]]["os_state"].startswith("T")
    for phase in cached.values():
        row, child = phase["row"], phase["adapter"]
        assert process_identity(row["pid"]) == (row["pgid"], row["start_identity"])
        assert ps[row["pid"]]["os_state"].startswith("T") and ps[row["pid"]]["ppid"] == owner["pid"]
        assert ps[child["adapter_pid"]]["os_state"].startswith("Z")
    holders = lsof_readonly(audit.LIVE / "scheduler.lock")
    assert set(holders) == {owner["pid"], *(v["row"]["pid"] for v in cached.values())}
    ctx, official, excluded = audit.official_context((SCOPE,))
    assert excluded["recovery"]["independent_recovery_identity"] == captured["exclusion_identity"]
    return ctx["base"], dict(
        at=audit.now(), task_rows_sha256=digest_json(s["tasks"]), transitions=s["transitions"],
        scheduler_status=audit.pin(audit.LIVE / "status.json"), sqlite_pause=s["paused"],
        owner=owner, lease_holders=holders, process_members=ps, formal_months=len(official["official"]),
        formal_keys=sum(official["official"].values()), excluded_task=excluded["task_id"],
        fiscal_index=audit.pin(audit.CTL / "自动财报162阶段验收索引_v1.json"),
        price_lock_holders_observed_without_flock=lsof_readonly(audit.HEAVY),
    )


def assert_same_live(before, after):
    for key in ("task_rows_sha256", "transitions", "scheduler_status", "sqlite_pause", "owner",
                "lease_holders", "formal_months", "formal_keys", "excluded_task", "fiscal_index"):
        assert before[key] == after[key], key


def controls():
    captured, source = read_metadata(FORMAL, FORMAL_SHA)
    earlier, plan_ref = read_metadata(EXPECTED_PLAN, EXPECTED_PLAN_SHA)
    plan = earlier["routes"][SCOPE]
    base, stopped = paused_readback(captured)
    old = captured["active_scope_cache"][SCOPE]
    out = Path(old["output_directory"])
    original = base["nodes"][SCOPE]
    for key in ("frozen_policy", "producer_attempt", "producer_ready", "producer_result"):
        audit.checked(old[key])
    terminal, native = audit.E.native(audit.LIVE, SCOPE, old["row"], "compute",
                                       original["task"]["command"], base["core"])
    assert native == old["native_producer"] and terminal["native_exit"] == terminal["supervisor_exit"] == 0
    ready = audit.read(Path(old["producer_ready"]["path"]))
    result = audit.read(Path(old["producer_result"]["path"]))
    assert ready["result"] == old["producer_result"] and ready["policy"] == old["frozen_policy"]
    assert ready["native_scope"] == SCOPE and result["keys"] == 754596
    assert result["prepared_objects"] == 709 and result["prepared_bytes"] == 350760923
    assert audit.read(Path(old["producer_attempt"]["path"]))["pid"] == terminal["pid"]
    refs, months = audit.E.verify_outputs(out, ready, result, MONTHS, base["months"])
    assert months == old["months"]
    assert sorted(refs.values(), key=lambda r: r["path"]) == sorted(old["payload_pins"], key=lambda r: r["path"])
    assert len(refs) == 896 and plan["phases"] == ["check"]
    return captured, old, plan, original, out, refs, stopped, source, plan_ref


def make_binding():
    captured, old, plan, original, out, refs, stopped, source, plan_ref = controls()
    data = dict(
        scope=SCOPE, initial_live=stopped, expected=plan["expectations"],
        old_ready=old["producer_ready"], old_result=old["producer_result"], old_compute=old["native_producer"],
        old_check_exit=None, old_check_receipt=None, original_scope_identity=original["identity"],
        prior_inventory=source, prior_plan=plan_ref, original_output=str(out),
        limits={"threads": 2, "rss_bytes": original["check_resource"]["rss_bytes"],
                "output_table_bytes": sum(r["bytes"] for r in refs.values()),
                "table_count": len(refs), "timeout_seconds": original["task"]["timeout_seconds"]},
        checker_code=audit.pin(Path(check_fiscal.__file__).resolve()),
        versioned=audit.pin(VERSIONED / "versioned.py"), launcher_code=audit.pin(Path(__file__).resolve()),
        uses_shared_heavy_lock=False, old_lease_write=False, waived_native_receipt=False,
    )
    assert data["limits"]["rss_bytes"] == 2 * 2**30
    audit.save(BINDING, data)
    return data


def install_io_guard(allowed_paths):
    numeric_reads = set()

    def guard(event, args):
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        flags = args[2]
        if flags & NO_WRITE_FLAGS:
            if not path.is_relative_to(WORK):
                raise ValueError(f"SHARED_OR_OUTSIDE_WRITE_FORBIDDEN {path}")
        elif path.name.endswith((".parquet", ".jsonl.gz", ".ndjson.gz", ".arrow")):
            if path not in allowed_paths:
                raise ValueError(f"NUMERIC_READ_NOT_IN_BOUND_COMPARISON_SET {path}")
            numeric_reads.add(path)

    sys.addaudithook(guard)
    return numeric_reads


def adapter(binding_digest):
    binding, binding_pin = read_metadata(BINDING, binding_digest)
    for key in ("checker_code", "versioned", "launcher_code", "prior_inventory", "prior_plan"):
        audit.checked(binding[key])
    captured, old, plan, original, out, refs, current, _, _ = controls()
    assert_same_live(binding["initial_live"], current)
    old_ready = audit.read(Path(old["producer_ready"]["path"]))
    payloads = {Path(p) for p in refs}
    oracle = {Path(r["expected_rows"]["path"]) for r in binding["expected"].values()}
    allowed = payloads | oracle
    observed = install_io_guard(allowed)
    assert binding["versioned"]["sha256"] == WRAPPER_SHA
    policy_ref, policy = versioned.original.config(POLICY, POLICY_SHA, execution=True)
    assert policy_ref == old["frozen_policy"]
    factory = versioned.install()
    _, _, _, _, _, frozen = factory(policy, list(MONTHS))
    assert frozen["calculation_plan"]["month_keys"] == 754596
    core = check_fiscal.comparator(policy)
    import pyarrow as pa
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    actual = {}
    for period in MONTHS:
        b = old_ready["commits"][period]
        assert not b["uncommitted"] and not b["pending"]
        expectation = binding["expected"][period]
        assert frozen["independent_ready"][period] == expectation["ready"]
        assert audit.read(audit.checked(expectation["ready"]))["months"][period]["expected_rows"] == expectation["expected_rows"]
        commits = {int(n): value for n, value in b["commits"].items()}
        actual[period] = check_fiscal.compare_month(
            core, period, out / f"period={period}", frozen["calculation_plan"]["months"][period],
            expectation["ready"], commits)
        assert actual[period]["states"] == old["months"][period]["state_counts"]
        print(json.dumps({"period": period, "keys": actual[period]["keys"],
                          "checks": actual[period]["independent_cases"],
                          "differences": actual[period]["difference_count"]}), flush=True)
    assert observed == allowed
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform != "darwin":
        rss *= 1024
    assert rss <= binding["limits"]["rss_bytes"]
    final = dict(
        status="PASS_ISOLATED_READONLY_D115_RECHECK", task_id=SCOPE, at=audit.now(), pid=os.getpid(),
        binding=binding_pin, producer_ready=old["producer_ready"], producer_result=old["producer_result"],
        original_stored_compute_exit=old["native_producer"]["exit"], prior_check_exit=None,
        months=actual, checked_unique_parquet=len(payloads), checked_unique_oracle_payloads=len(oracle),
        prepared_objects_read=0, production_calculations=0, full_key_arithmetic=False,
        strict_published_PIT=False, peak_rss_bytes=rss, formal_posted=False,
        comparator=policy["adapter_controls"]["fiscal_comparator"])
    audit.save(RESULT, final)


def run():
    binding = make_binding()
    binding_ref = audit.pin(BINDING)
    LOCAL.mkdir()
    node = {
        "id": SCOPE,
        "cwd": str(WORK),
        "outputs": [str(WORK)],
        "check_command": [str(audit.PYTHON), "-B", "-u", str(Path(__file__).resolve()),
                          "adapter", binding_ref["sha256"]],
        "timeout_seconds": min(binding["limits"]["timeout_seconds"], 900),
    }
    identity = digest({"isolated_comparison_binding": binding_ref, "original": binding["original_scope_identity"]})
    token = __import__("secrets").token_hex(16)
    rsrc = {"rss_bytes": binding["limits"]["rss_bytes"], "threads": 2, "output_bytes": 2**20}
    with state.owner(LOCAL) as lease:
        worker = spawn(node, identity, "check", "isolated_read_only", 1, rsrc, LOCAL, lease, 2**18, token)
        stable_identity = process_identity(worker.pid)
        launch = dict(at=audit.now(), task_id=SCOPE, task_identity=identity, claim_token=token,
                      worker_pid=worker.pid, worker_start_identity=stable_identity,
                      argv=node["check_command"], argv_sha256=digest(node["check_command"]),
                      local_lease_fd=lease, hard_limits=rsrc, timeout_seconds=node["timeout_seconds"])
        audit.save(WORK / "CHECK_LAUNCH.json", launch)
        reason = None
        try:
            while worker.process.poll() is None:
                worker.drain()
                worker.last_rss = group_rss().get(worker.pid, 0)
                worker.peak_rss = max(worker.peak_rss, worker.last_rss)
                if worker.last_rss > rsrc["rss_bytes"] or time.monotonic() > worker.deadline:
                    reason = "OWNED_COMPARISON_RESOURCE_LIMIT"
                    assert stable_identity is not None and process_identity(worker.pid) == stable_identity
                    worker.stop()
                    break
                time.sleep(0.2)
        finally:
            if worker.process.poll() is None:
                assert stable_identity is not None and process_identity(worker.pid) == stable_identity
                worker.stop()
        assert worker.pid not in group_rss()
        worker.drain(final=True)
        worker.process.stdout.close()
        started = pipeline.launch_proof(worker.directory, token)
        completed = pipeline.completion_proof(worker.directory, started)
        terminal = pipeline.terminal_proof(worker.directory, started, completed)
        terminal.update(
            at=audit.now(), phase="check", mode="isolated_read_only", reason=reason,
            supervisor_exit=worker.process.returncode, sampled_group_rss_peak_bytes=worker.peak_rss,
            source="OWN_SUBPROCESS_WAIT_AND_PINNED_ADAPTER_COMPLETION",
            argv_sha256=launch["argv_sha256"], sqlite_written=False,
        )
        audit.save(WORK / "CHECK_EXIT.json", terminal)
    _, now = paused_readback(audit.read(FORMAL))
    assert_same_live(binding["initial_live"], now)
    audit.save(WORK / "FINAL_STATE.json", now)
    assert terminal["supervisor_exit"] == terminal["native_exit"] == 0 and terminal["reason"] is None, terminal
    assert started["argv_sha256"] == launch["argv_sha256"]
    assert started["pid"] == launch["worker_pid"] == terminal["supervisor_pid"]
    assert completed["adapter_pid"] == terminal["adapter_pid"] == audit.read(RESULT)["pid"]
    print(json.dumps({"status": "PASS", "keys": 754596, "independent_cases": 5832,
                      "worker_pid": started["pid"], "adapter_pid": terminal["pid"]}), flush=True)


if __name__ == "__main__":
    assert __debug__
    match sys.argv[1:]:
        case ["run"]:
            run()
        case ["adapter", binding_sha]:
            adapter(binding_sha)
        case _:
            sys.exit("usage: recheck.py run")

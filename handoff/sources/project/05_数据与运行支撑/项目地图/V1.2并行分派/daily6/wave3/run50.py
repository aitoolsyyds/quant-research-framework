"""Register, queue and run only OTHER39 daily6 bucket 50/2023 in this wave."""
import argparse
from collections import Counter
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave1"))
import verify as S

TASK, KEYS, SAMPLES = S.FOLLOW, 72444, 72
PREP = S.FROZEN / TASK / "execution_v1"
TEMPLATE = S.owned_native(S.PRIMARY)
RUN = HERE / "run_001"
ORACLE = RUN / "oracle"
OUTPUT = RUN / "outputs/real_first"
LOCK = S.PARALLEL / "v12-heavy.lock"
FISCAL = S.PARALLEL / "fiscal/wave10"
MONTHLY = S.PARALLEL / "monthly/wave9"
TECH = S.PARALLEL / "technical/wave7"
OLD_QUEUE = S.GOAL / "daily6_future318_continuation_v2"
PYTHON = str(S.PROJECT / ".venv-qlib/bin/python")
SCHEDULER = S.PIPE / "scheduler_v2/pipeline.py"
FORMAL49 = HERE.parent / "wave2/FORMAL_ACCEPTANCE_49_2023.json"
REGISTRATION = HERE / "REGISTRATION_RELEASE.json"

def require(condition, detail):
    if not condition:
        raise ValueError(detail)

def now():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()

def write(path, data):
    require(path.resolve().is_relative_to(HERE), "WAVE3_DESTINATION_REQUIRED")
    with path.open("x") as output:
        json.dump(data, output, ensure_ascii=False, indent=2)
        output.write("\n")

def preserve(path, data):
    if not path.exists():
        write(path, data)
    require(S.read(path) == data, f"EXISTING_WAVE3_ARTIFACT_DIFFERS {path}")

def event(name, **fields):
    with (HERE / "ACTIVITY.jsonl").open("a") as stream:
        stream.write(json.dumps(dict(at=now(), event=name, **fields), ensure_ascii=False) + "\n")
        stream.flush()
        os.fsync(stream.fileno())

def formal_readback():
    raw = (S.CTL / "验收记录.jsonl").read_bytes()
    events = [json.loads(line) for line in raw.splitlines()]
    progress = S.read(S.CTL / "阶段进度百分比_当前.json")[S.AXIS]
    posted = S.read(FORMAL49)
    event49, = [r for r in events if r.get("event") == S.EVENT and r.get("task_id") == S.PRIMARY]
    require(posted["status"] == "FORMALLY_ACCEPTED" and posted["event"] == event49
            and posted["added_keys"] == 73554 and posted["replay_additions"] == 0, "FORMAL_49_PROOF_MISMATCH")
    S.verify_pins([posted["candidate"], posted["copy_rehearsal"]])
    daily = [r for r in events if r.get("event") == S.EVENT]
    require(len({r["task_id"] for r in daily}) == len(daily) == progress["accepted_bucket_years"]
            and sum(r["keys"] for r in daily) == progress["accepted_keys"], "FORMAL_TOTAL_DRIFT")
    require(not any(r.get("task_id") == TASK or TASK in (r.get("slots") or []) for r in events),
            "50_2023_ALREADY_FORMALLY_CLAIMED")
    require(not S.owned_native(TASK).exists(), "HISTORICAL_50_2023_PATH_APPEARED")
    queue = S.read(OLD_QUEUE / "QUEUE.json")["tasks"]
    past = S.read(OLD_QUEUE / "PROGRESS.json")
    require(queue[:len(past)] == [r["task"] for r in past] and queue[len(past):len(past) + 2] ==
            [S.PRIMARY, TASK], "HISTORICAL_QUEUE_ORDER_MISMATCH")
    return dict(axis=progress, formal49=S.pin(FORMAL49), queue=S.pin(OLD_QUEUE / "QUEUE.json"),
                old_queue_progress=S.pin(OLD_QUEUE / "PROGRESS.json"), task_not_formal=True)

def exact_entry(plan):
    old_entry = TEMPLATE / "entry.py"
    release = S.read(TEMPLATE / "RELEASE.json")
    S.verify_pins(release["pins"])
    text = old_entry.read_text()
    replaces = {
        repr(S.read(TEMPLATE / "REQUEST.json")["plan"]): repr(plan),
        "HERE.parents[1]/'本地自动流水线_2026-12-03'": f"Path({str(S.PIPE)!r})",
    }
    for old, new in replaces.items():
        require(text.count(old) == 1, "ORIGINAL_ENTRY_BINDING_DRIFT")
        text = text.replace(old, new)
    require(text.count(S.PRIMARY) == 2, "ORIGINAL_TASK_BINDING_DRIFT")
    text = text.replace(S.PRIMARY, TASK)
    compile(text, str(RUN / "entry.py"), "exec")
    return text

def make_registry():
    policy = S.read(TEMPLATE / "policy.json")
    require(len(policy["entries"]) == 2, "EXACT_ROLE_REGISTRY_REQUIRED")
    policy.update(state_dir=str(RUN / "state"), output_roots=[str(RUN / "outputs")])
    for row in policy["entries"]:
        require(len(row["argv_prefix"]) == 4 and row["argv_prefix"][-1] == str(TEMPLATE / "entry.py")
                and row["cwd"] == str(TEMPLATE), "TEMPLATE_POLICY_BINDING")
        row["cwd"] = str(RUN)
        row["argv_prefix"][-1] = str(RUN / "entry.py")
        row["tail_regex"] = [row["role"], re.escape(str(OUTPUT))]
        row["pins"] = [S.pin(RUN / "entry.py") if p["path"] == str(TEMPLATE / "entry.py") else p
                       for p in row["pins"]]
    require(not policy.get("reuse_roots"), "NO_UNRELATED_OUTPUT_ROOT")
    return policy

def configure(inputs):
    config = S.read(TEMPLATE / "config.json")
    task, = config["tasks"]
    task.update(id=TASK, cwd=str(RUN), inputs=inputs, outputs=[str(OUTPUT)])
    for key, role in (("command", "compute"), ("check_command", "check")):
        task[key] = [PYTHON, "-B", "-u", str(RUN / "entry.py"), role, str(OUTPUT)]
    require(task["resume_policy"] == "fresh_only" and task["max_attempts"] == 1, "ORIGINAL_RESOURCE_POLICY_CHANGED")
    return config

def command(config, policy, action):
    return [PYTHON, "-B", "-u", str(SCHEDULER), "--config", str(config), "--policy", str(policy), action]

def native_phase(name, argv, *, lease=None, timeout=None):
    folder = RUN / "native"
    folder.mkdir(exist_ok=True)
    launch = folder / f"{name}.launch.json"
    log = folder / f"{name}.log"
    terminal = folder / f"{name}.exit.json"
    require(not any(p.exists() for p in (launch, log, terminal)), f"{name} already started")
    inherited = () if lease is None else (lease,)
    with log.open("xb") as stream:
        child = subprocess.Popen(argv, cwd=RUN, stdout=stream, stderr=subprocess.STDOUT,
                                 pass_fds=inherited, start_new_session=True)
        write(launch, dict(at=now(), argv=argv, cwd=str(RUN), pid=child.pid, parent_pid=os.getpid(),
                           shared_lease_fd=lease))
        try:
            code = child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            child.terminate()
            try:
                code = child.wait(timeout=12)
            except subprocess.TimeoutExpired:
                child.kill()
                code = child.wait()
            write(terminal, dict(at=now(), pid=child.pid, native_exit=code, reason="phase_timeout",
                                 native_wait=True, log=S.pin(log), launch=S.pin(launch)))
            raise
    write(terminal, dict(at=now(), pid=child.pid, native_exit=code, reason=None, native_wait=True,
                         log=S.pin(log), launch=S.pin(launch)))
    return code, log, terminal

def stage():
    baseline = formal_readback()
    frozen, = [r for r in S.read(S.FROZEN / "ALL_SCOPE_READY.json")["records"] if r["task"] == TASK]
    ready = S.read(PREP / "READY.json")
    plan_ref = ready["first_bucket_plan"]
    full = S.read(plan_ref["path"])
    input_proof = S.validate_input(dict(plan=plan_ref, scope=frozen["scope"], bucket=50,
                                        keys=KEYS), hash_cache=True)
    projected = S.read(PREP / "PROJECTION_SCOPE.json")
    require(projected["plan"] == plan_ref and projected["samples"] == ready["sample_plan"]
            and full["output_keys"] == KEYS and full["exact_candidate_frame_count"] == 1437
            and not full["execution_enabled"] and full["projected_raw_archive_bytes"] == 0,
            "EXACT_PREPARED_SCOPE_REQUIRED")
    ready_refs = [S.pin(PREP / "READY.json"), S.pin(PREP / "PROJECTION_SCOPE.json"),
                  frozen["scope"], plan_ref, ready["sample_plan"], ready["targets"]]
    sources = [
        S.pin(S.FROZEN / "oracle_job.py"), S.pin(S.FROZEN / "build_ordinary_production_v1.py"),
        S.pin(TEMPLATE / "entry.py"), S.pin(TEMPLATE / "policy.json"), S.pin(TEMPLATE / "config.json"),
        S.pin(SCHEDULER), S.pin(SCHEDULER.with_name("contracts.py")), S.pin(SCHEDULER.with_name("processes.py")),
        S.pin(Path(__file__)),
    ]
    S.verify_pins(ready_refs + full["parts"] + list(projected["code"].values()) + sources)
    RUN.mkdir(exist_ok=True)
    entry = RUN / "entry.py"
    text = exact_entry(plan_ref)
    if not entry.exists():
        with entry.open("x") as stream:
            stream.write(text)
    require(entry.read_text() == text, "EXISTING_ENTRY_DRIFT")
    policy = RUN / "policy.json"
    preserve(policy, make_registry())
    preliminary = RUN / "config.control-plan.json"
    preserve(preliminary, configure(ready_refs))
    require(not (RUN / "state").exists() and not OUTPUT.exists() and not ORACLE.exists(), "50_2023_ALREADY_STARTED")
    old_result, old_log, old_exit = native_phase(
        "unchanged_policy_denial_release", command(preliminary, TEMPLATE / "policy.json", "plan"), timeout=45)
    old_body = S.read(old_log)
    require(old_result != 0 and old_body["status"] == "REJECTED", "HISTORICAL_POLICY_DID_NOT_REJECT_FRESH_SCOPE")
    result, log, terminal = native_phase("control_plan_release", command(preliminary, policy, "plan"), timeout=45)
    verified = S.read(log)
    require(result == 0 and verified["dry_run"] and [r["id"] for r in verified["tasks"]] == [TASK]
            and verified["tasks"][0]["resume_policy"] == "fresh_only"
            and not (RUN / "state").exists() and not OUTPUT.exists(), "ORIGINAL_NATIVE_PLAN_DID_NOT_ADMIT_EXACT_SCOPE")
    write(REGISTRATION, dict(scope=TASK, at=now(), baseline=baseline, input_proof=input_proof,
          frozen_control_refs=ready_refs, original_code_refs=sources, prepared_part_refs=full["parts"],
          oracle_source_pins=list(projected["code"].values()),
          exact_policy=S.pin(policy), exact_entry=S.pin(entry), control_config=S.pin(preliminary),
          control_plan=S.pin(log), control_plan_exit=S.pin(terminal), old_policy_denial=old_body,
          old_policy_denial_exit=S.pin(old_exit), production_expected_materialized=False,
          native_state_created=False, actual_production_launched=False,
          original_policy_extension_scope="this isolated scheduler policy only"))
    event("CONTROL_PLAN_PASSED", task=TASK, policy=S.pin(policy), provisional_plan=S.pin(log))
    print(json.dumps(S.pin(REGISTRATION), ensure_ascii=False))

def process_snapshot():
    probe = subprocess.run(["lsof", "-nP", str(LOCK)], capture_output=True, text=True)
    ids = [line.split()[1] for line in probe.stdout.splitlines()[1:]]
    tasks = subprocess.run(["ps", "-ww", "-p", ",".join(ids), "-o", "pid,ppid,stat,command"],
                           capture_output=True, text=True).stdout.splitlines() if ids else []
    return dict(openers=ids, processes=tasks, acquisition_attempted=False)

def gate():
    fiscal_exit = FISCAL / "queue_wait.exit"
    fiscal_compute = FISCAL / "run-001/compute.exit.json"
    fiscal_check = FISCAL / "run-001/check.exit.json"
    month_verify = MONTHLY / "month61.43.2013/VERIFIED.json"
    month_result = MONTHLY / "RESULT.json"
    month_exit = MONTHLY / "production_run.exit"
    # The already ordered technical wave explicitly waits for this daily6 scope.
    tech_policy = TECH / "run_wave7.py"
    tech_code = tech_policy.read_text()
    require("other39-daily6.50.2023" in tech_code and "and daily_cleared)" in tech_code,
            "TECHNICAL_LATER_ORDER_UNRESOLVED")
    queue = S.read(MONTHLY / "QUEUED.json")
    require(queue["scope"] == "month61.43.2013", "MONTHLY_PREDECESSOR_SCOPE_DRIFT")
    fiscal_ready = fiscal_exit.is_file() and fiscal_exit.read_text().strip() == "0"
    fiscal_pass = fiscal_ready and all(p.is_file() and S.read(p).get("exit_code") == 0
                                       for p in (fiscal_compute, fiscal_check))
    month_body = S.read(month_verify) if month_verify.exists() else {}
    month_pass = (month_body.get("status") == "PASS" and month_body.get("scope") == "month61.43.2013"
                  and month_exit.exists() and month_exit.read_text().strip() == "0")
    if fiscal_pass:
        for phase, terminal in (("compute", fiscal_compute), ("check", fiscal_check)):
            child = S.read(FISCAL / "run-001" / f"{phase}.identity.json")
            require(S.read(terminal)["pid"] == child["pid"] and
                    (child["inherited_lock_device"], child["inherited_lock_inode"]) ==
                    (LOCK.stat().st_dev, LOCK.stat().st_ino), "FISCAL_PREDECESSOR_NATIVE_LOCK_IDENTITY")
    if month_pass:
        require(month_body["B_summary"]["differences"] == {"structure": 0, "sample": 0},
                "MONTHLY_PREDECESSOR_DIFFERENCES")
        S.verify_pins([month_body["native_compute"]["receipt"], month_body["native_B"]["receipt"],
                       month_body["B_receipt"]])
        for name in ("native_compute", "native_B"):
            native = S.read(month_body[name]["receipt"]["path"])
            require(native["native_exit"] == native["supervisor_exit"] == 0,
                    "MONTHLY_PREDECESSOR_NATIVE_EXIT")
    observation = process_snapshot()
    unexpected = [line for line in observation["processes"][1:]
                  if int(line.split()[0]) != os.getpid()
                  and not any(term in line for term in ("fiscal/wave10/", "monthly/wave9/"))]
    pieces = [fiscal_exit, fiscal_compute, fiscal_check, month_verify, month_exit, month_result,
              MONTHLY / "QUEUED.json", tech_policy, TECH / "queue_attempt.exit"]
    fiscal_error = fiscal_exit.is_file() and not fiscal_ready
    month_error = month_exit.is_file() and month_exit.read_text().strip() not in {"", "0"}
    return dict(fiscal_2017_10_11_native_pass=bool(fiscal_pass), monthly_43_2013_native_pass=bool(month_pass),
                failed_predecessor=fiscal_error or month_error,
                technical_7_behind_this_scope=True, unexpected_shared_lock_openers=unexpected,
                exact_predecessor_proofs={p.name if p.parent != FISCAL else str(p.relative_to(S.PARALLEL)):
                                          S.pin(p) if p.is_file() else None for p in pieces},
                ready=bool(fiscal_pass and month_pass and not unexpected), **observation)

def finished_phase(phase):
    launch = RUN / "native" / f"{phase}.launch.json"
    path = RUN / "native" / f"{phase}.exit.json"
    terminal = S.read(path)
    require(terminal["native_exit"] == 0 and terminal["reason"] is None and terminal["native_wait"]
            and terminal["launch"] == S.pin(launch) and terminal["pid"] == S.read(launch)["pid"],
            "NO_NATIVE_ZERO_FOR_PHASE " + phase)
    S.verify_pins([terminal["launch"], terminal["log"]])
    return [S.pin(launch), S.pin(path)]

def oracle_child(phase, fd):
    admitted = S.read(RUN / "HEAVY_ADMISSION.json")
    require(admitted["task"] == TASK and admitted["pid"] == os.getppid() and admitted["descriptor"] == fd,
            "ORACLE_REQUIRES_INHERITED_WAVE3_LEASE")
    require(same_lock(fd) == {key: admitted[key] for key in ("device", "inode")},
            "ORACLE_ADMISSION_LEASE_MISMATCH")
    binding = S.load("daily6_wave3_original_oracle", S.FROZEN / "oracle_job.py")
    project, expected = binding.bind(ORACLE)
    if phase == "projection":
        result = project.materialize(S.pin(PREP / "PROJECTION_SCOPE.json"), ORACLE / "PROJECTION.json")
    else:
        require(phase == "expected", "INVALID_ORACLE_PHASE")
        result = expected.calculate(S.pin(ORACLE / "PROJECTION.json"), S.pin(ORACLE / "EXPECTED_SCOPE.json"),
                                    ORACLE / "EXPECTED_CANDIDATE.json")
    print(json.dumps(result, ensure_ascii=False))

def prepare_native_config(registration, fd):
    ORACLE.mkdir()
    (ORACLE / "READY.json").write_bytes((PREP / "READY.json").read_bytes())
    script = str(Path(__file__).resolve())
    rc, _, _ = native_phase("projection", [PYTHON, "-B", "-u", script, "oracle", "projection", str(fd)],
                            lease=fd, timeout=7200)
    require(rc == 0, "ORIGINAL_PROJECTION_NONZERO")
    ready = S.read(PREP / "READY.json")
    release = dict(status="RELEASED_OTHER6_72_INDEPENDENT_EXPECTATION", stage="calculation_correctness_only",
                   efficacy_authorized=False, projection=S.pin(ORACLE / "PROJECTION.json"), samples=ready["sample_plan"],
                   code={name: S.pin(S.GOAL / "other6_preparation" / name)
                         for name in ("calculate_expected.py", "oracle_adapter.py", "materialize_samples.py")})
    write(ORACLE / "EXPECTED_SCOPE.json", release)
    rc, _, _ = native_phase("expected", [PYTHON, "-B", "-u", script, "oracle", "expected", str(fd)],
                            lease=fd, timeout=7200)
    require(rc == 0, "ORIGINAL_EXPECTED_NONZERO")
    expected_path = ORACLE / "EXPECTED_CANDIDATE.json"
    independent = S.read(expected_path)
    fixed = S.read(PREP / "SAMPLES.json")
    require(len(independent["values"]) == SAMPLES == independent["sample_count"]
            and {tuple(r["key"]) for r in independent["values"]} == {tuple(r["key"]) for r in fixed["samples"]}
            and not independent["production_operators_imported"] and not independent["production_results_opened"],
            "EXACT_FIXED_72_ORACLE_VALUES")
    S.verify_pins([independent[k] for k in ("plan", "samples", "source_specs", "input_projection", "release")])
    states = Counter(r["state"] for r in independent["values"])
    require(set(states) <= {"FINITE", "SOURCE_NULL"}, "UNEXPECTED_ORACLE_STATES")
    original_proofs = finished_phase("projection") + finished_phase("expected")
    oracle_root = RUN / "ORACLE_ROOT_ACCEPTANCE.json"
    write(oracle_root, dict(status="NEW_BUCKET00_INDEPENDENT72_ROWS_AND_NATIVE_PROOFS_ROOT_REVIEWED", task=TASK,
          keys=KEYS, samples=SAMPLES, states=dict(states), candidate=S.pin(expected_path),
          projection=S.pin(ORACLE / "PROJECTION.json"), native=original_proofs,
          all_keys_independent_arithmetic=False, effects=False))
    independent.update(status="OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY", candidate=S.pin(expected_path),
                       native_parent_review=S.pin(oracle_root),
                       limitations=S.read(TEMPLATE / "EXPECTED_READY.json")["limitations"])
    write(RUN / "EXPECTED_READY.json", independent)
    adoption = S.read(TEMPLATE / "ADOPTION.json")
    adoption.update(plan=ready["first_bucket_plan"], independent_ready=S.pin(RUN / "EXPECTED_READY.json"),
                    scope=f"Exact frozen {TASK}; user Goal calculation correctness only")
    write(RUN / "ADOPTION.json", adoption)
    request = S.read(TEMPLATE / "REQUEST.json")
    request.update(output=str(OUTPUT), plan=ready["first_bucket_plan"], adoption=S.pin(RUN / "ADOPTION.json"),
                   independent_ready=adoption["independent_ready"])
    write(RUN / "REQUEST.json", request)
    old_pins = S.read(TEMPLATE / "RELEASE.json")["pins"]
    updated = []
    for ref in old_pins:
        path = Path(ref["path"])
        if path.is_relative_to(TEMPLATE):
            updated.append(S.pin(RUN / path.relative_to(TEMPLATE)))
        elif path.name == "PLAN.json":
            updated.append(ready["first_bucket_plan"])
        else:
            S.match(ref)
            updated.append(ref)
    write(RUN / "RELEASE.json", dict(pins=updated, effects=False))
    config = RUN / "config.json"
    write(config, configure([S.pin(RUN / name) for name in (
        "REQUEST.json", "EXPECTED_READY.json", "ADOPTION.json", "ORACLE_ROOT_ACCEPTANCE.json", "RELEASE.json")]
        + [ready["first_bucket_plan"], registration["exact_policy"]]))
    rc, _, _ = native_phase("producer_preflight", [PYTHON, "-B", str(RUN / "entry.py"), "preflight"], lease=fd,
                            timeout=60)
    require(rc == 0, "ORIGINAL_PRODUCER_PREFLIGHT_NONZERO")
    rc, log, terminal = native_phase("production_plan", command(config, RUN / "policy.json", "plan"), lease=fd,
                                     timeout=60)
    require(rc == 0 and S.read(log)["dry_run"] and S.read(log)["tasks"][0]["id"] == TASK,
            "FINAL_NATIVE_PLAN_DENIED")
    event("FINAL_PLAN_PASSED", plan=S.pin(log), exit=S.pin(terminal))
    return config

def same_lock(fd):
    device = LOCK.stat()
    held = os.fstat(fd)
    require((held.st_dev, held.st_ino) == (device.st_dev, device.st_ino), "SHARED_LOCK_INODE_DRIFT")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return dict(device=held.st_dev, inode=held.st_ino)

def verified_result(config, scheduler_exit, admission):
    attempt = RUN / "state/attempts" / TASK
    receipt_path = attempt / "check-001/receipt.json"
    receipt = S.read(receipt_path)
    status = S.read(RUN / "state/status.json")
    require(status["counts"]["passed"] == status["counts"]["total"] == 1
            and receipt["status"] == "passed" and receipt["complete"] and receipt["task_id"] == TASK
            and receipt["scope"]["serial"] == S.read(PREP / "PLAN.json")["scope"]
            and receipt["efficacy_authorized"] is False, "ORIGINAL_NATIVE_VALIDATOR_NOT_PASSED")
    counts = receipt["observed"]["counts"]
    require(counts == dict(structure=dict(checked=KEYS, expected=KEYS, differences=0, mode="full"),
                           numeric=dict(checked=SAMPLES, expected=SAMPLES, differences=0, mode="prespecified_sample")),
            "ORIGINAL_COMPARISON_COUNT_MISMATCH")
    binding = S.read(RUN / "native/production_plan.log")["tasks"][0]
    require(receipt["task_identity"] == binding["identity"], "RECEIPT_NATIVE_PLAN_IDENTITY_DRIFT")
    ready_path = OUTPUT / "RESULT_READY.json"
    ready = S.read(ready_path)
    native = {}
    for phase in ("compute", "check"):
        path = attempt / f"{phase}-001/exit.json"
        body = S.read(path)
        require(body["phase"] == phase and body["native_exit"] == body["supervisor_exit"] == 0
                and body["reason"] is None and not body["reconciled_orphan"], f"NATIVE_{phase}_EXIT_DRIFT")
        S.verify_pins(body["proofs"].values())
        native[phase] = dict(exit=S.pin(path), worker_log=S.pin(path.parent / "worker.log"), proofs=body["proofs"])
        if phase == "compute":
            require(ready["pid"] == body["pid"] == body["adapter_pid"], "ORIGINAL_PRODUCER_PID_DRIFT")
    comparison_pins = receipt["observed"]["pins"]
    S.verify_pins(comparison_pins)
    parts = [p["pin"] for p in ready["partitions"]]
    S.verify_pins(parts)
    require(ready["keys"] == KEYS == sum(p["keys"] for p in ready["partitions"])
            and {Path(p["path"]) for p in parts} == set(OUTPUT.glob("native=*.jsonl.gz")),
            "EXACT_NATIVE_PARTITION_SET")
    return dict(status="PASS", scope_id=TASK, at=now(), independent_comparison=counts["numeric"],
                structure=counts["structure"], receipt=S.pin(receipt_path), native=native, partitions=parts,
                ready=S.pin(ready_path), calculation_status=S.pin(RUN / "state/status.json"),
                config=S.pin(config), policy=S.pin(RUN / "policy.json"), scheduler_exit=S.pin(scheduler_exit),
                admission=S.pin(admission), oracle=finished_phase("projection")+finished_phase("expected"),
                formal_readback=formal_readback(), formal_writes=0, old_paths_written=False, clickup_written=False)

def execute_when_clear(status):
    proof = S.read(REGISTRATION)
    for reference in (proof["frozen_control_refs"] + proof["original_code_refs"] + proof["prepared_part_refs"]
                      + proof["oracle_source_pins"]
                      + [proof["exact_policy"], proof["exact_entry"], proof["control_plan"], proof["control_plan_exit"]]):
        S.match(reference)
    with LOCK.open("rb") as lease:
        try:
            ident = same_lock(lease.fileno())
        except BlockingIOError:
            return False
        # Fiscal and monthly work completed before joining flock; confirm factual state after admission.
        require(status["ready"] and gate()["ready"], "PREDECESSOR_ORDER_CHANGED_AFTER_LOCK")
        fresh = formal_readback()
        require(shutil.disk_usage(RUN).free > (8 << 30) + (64 << 20),
                "ORIGINAL_DISK_RESERVE_UNAVAILABLE")
        require(not (RUN / "state").exists() and not OUTPUT.exists() and not ORACLE.exists(),
                "EXISTING_ISOLATED_ATTEMPT_REQUIRES_READBACK")
        admission = RUN / "HEAVY_ADMISSION.json"
        write(admission, dict(at=now(), task=TASK, pid=os.getpid(), descriptor=lease.fileno(),
                             lock=str(LOCK), formal_readback=fresh, predecessor_state=status, **ident))
        event("SHARED_HEAVY_ACQUIRED", scope=TASK, admission=S.pin(admission))
        config = prepare_native_config(proof, lease.fileno())
        code, _, terminal = native_phase("scheduler", command(config, RUN / "policy.json", "run"),
                                         lease=lease.fileno())
        require(code == 0, "ORIGINAL_NATIVE_SCHEDULER_NONZERO")
        report = verified_result(config, terminal, admission)
        write(HERE / "RESULT.json", report)
        event("NATIVE_COMPUTE_AND_FIXED_COMPARISON_PASSED", result=S.pin(HERE / "RESULT.json"))
    return True

def wait_for_predecessors(wait_seconds):
    deadline = time.monotonic() + wait_seconds
    previous = None
    while True:
        state = gate()
        digest = {k: state[k] for k in ("fiscal_2017_10_11_native_pass", "monthly_43_2013_native_pass",
                                        "ready", "openers", "unexpected_shared_lock_openers")}
        if digest != previous:
            event("PREDECESSOR_OBSERVED", **state)
            previous = digest
        if state["failed_predecessor"]:
            event("PREDECESSOR_FAILED_NO_DAILY6_LAUNCH", verified=state)
            return 75
        if state["ready"] and execute_when_clear(state):
            return 0
        if time.monotonic() >= deadline:
            event("WAIT_BUDGET_REACHED", attempted_production=False)
            return 75
        time.sleep(min(40, max(1, deadline - time.monotonic())))

def main():
    require(__debug__, "PRODUCTION_CONTRACT_REQUIRES_ASSERTIONS")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("stage", "observe", "wait", "oracle"))
    parser.add_argument("extra", nargs="*")
    args = parser.parse_args()
    if args.action == "stage":
        stage()
    elif args.action == "observe":
        print(json.dumps(gate(), ensure_ascii=False))
    elif args.action == "oracle":
        phase, fd = args.extra
        oracle_child(phase, int(fd))
    else:
        seconds, = args.extra
        with (HERE / "queue-owner.lock").open("a+b") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
            event("WAIT_REGISTERED_AFTER_EXISTING_PREDECESSORS", scope=TASK, pid=os.getpid())
            return wait_for_predecessors(int(seconds))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())

"""Wave29 release validation and inherited paired dispatch for the original controller."""
import argparse
import ast
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
from subprocess import SubprocessError
import sys
import tempfile
import time
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from contract import (BRANCHES, CLAIM, DAY, DAY_OWNER, DAY_RESULT, FBOARD, FHOME, FRUN, HERE, ISSUER, LANES,
                      MONTH, MONTHLY, MONTH_OWNER, PAIR, PY, REAL_LOCK, W24, W28, checked, contract, encode, load,
                      lock_stat, need, pin, read, read_pin, rebind)
import fiscal_gate
from pair_parent import SIGNALS, drain, journal_launch, now, observed_openers, runtime, seal, wait_all

RUNS = HERE / "controller_runs"
DECISION = "RUN_DAILY60_2023_AND_MONTH43_2016_AFTER_WAVE18"


def engine(sources):
    previous = read_pin(sources["previous_controller"])
    old_contract = read_pin(previous["files"]["contract"])
    source = checked(old_contract["original_parent_source"])
    need(source == W24, "ORIGINAL_PAIR_ENGINE")
    names = {"await_day_prepare", "joined", "collect_real", "final_daily_plan", "month_preflight"}
    functions = [node for node in ast.parse(source.read_text()).body
                 if isinstance(node, ast.FunctionDef) and node.name in names]
    need({node.name for node in functions} == names, "ORIGINAL_CALLBACKS_CHANGED")
    scope = globals() | {"CONTRACT": BRANCHES / "PAIR_CONTRACT.json"}
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), scope)
    return SimpleNamespace(**{k: scope[k] for k in names})


def open_job(name):
    need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", name) is not None, "EXACT_JOB_NAME")
    job = RUNS / name
    need(job.resolve() == job, "JOB_PATH_ALIAS")
    return job


def issued(path, value):
    """Publish an immutable claim with an atomic no-replacement link."""
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".issue-") as stream:
        stream.write(encode(value) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())
        try:
            os.link(stream.name, path)
        except FileExistsError:
            raise ValueError("PAIR_ALREADY_ISSUED") from None
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return pin(path)


def slot_binding(request_ref, request, formal, lock):
    return dict(issuer_chat=ISSUER, decision=DECISION, pair=PAIR, contract_sha256=request["contract_sha256"],
                request=request_ref, controller_pid=request["pid"], controller_identity=request["identity"],
                shared_lock=lock, fiscal_formal=formal)


def verify_slot(slot, expected, actual_pid, identity, predecessor, moment):
    need(slot == expected | {k: slot[k] for k in ("start_at", "end_at")}, "EXACT_SIGNED_PAIR_BINDING")
    need(slot["controller_pid"] == actual_pid and tuple(slot["controller_identity"]) == identity,
         "WRONG_LIVE_PAIR_PARENT")
    start, end = (fiscal_gate.timestamp(slot[k]) for k in ("start_at", "end_at"))
    need(max(fiscal_gate.timestamp(predecessor[k]) for k in ("closed_at", "posted_at")) <= start <= moment < end,
         "PAIR_EXPIRED_OR_PREMATURE_SLOT")
    return time.monotonic() + (end - moment).total_seconds()


def installed_month(case, create=False):
    c, _, _, _, _, _, node, _ = case
    m = c["month"]
    task = node["task"] | {"cwd": m["owner"], "outputs": [m["output"]]}
    adapter = pin(HERE / "month_adapter.py")
    for key, phase in (("command", "compute"), ("check_command", "check")):
        task[key] = task[key][:3] + [adapter["path"], m["owner"], phase, MONTH]
    from contracts import digest
    binding = node["isolated_binding"] | {"task": task, "adapter": adapter}
    identity = digest(binding)
    path = MONTH_OWNER / f"{MONTH}.native_plan.json"
    expected = node | {"task": task, "isolated_binding": binding, "identity": identity}
    if create:
        MONTH_OWNER.mkdir()
        seal(path, expected)
    need(read(path) == expected, "MONTH_REBOUND_PLAN_DRIFT")
    return c | {"month": m | {"node": pin(path), "identity": identity}}


def resources(c, available):
    cap = c["resource_group"]
    need(available() >= cap["rss"] and shutil.disk_usage(HERE).free >= cap["disk_reserve"] + cap["output_bytes"],
         "PAIR_RESOURCE_BUDGET")


def fresh(case):
    c, _, sources, _, _, _, _, queue = case
    need(not CLAIM.exists() and not os.path.lexists(CLAIM), "PAIR_ALREADY_ISSUED")
    need(not any(os.path.lexists(p) for p in (BRANCHES, DAY_OWNER, DAY_RESULT)), "PAIR_OUTPUT_ALREADY_OWNED")
    failed = read_pin(sources["failed_dispatch"])
    wait, result = (read_pin(failed[name]) for name in ("WAIT.json", "RESULT.json"))
    old_paths = Path(failed["producer_preflight.log"]["path"])
    old_owner = old_paths.parent.parent
    old_job = Path(failed["WAIT.json"]["path"]).parent
    need(wait["native_exit"] == 1 and set(result["waits"]) == {"daily"}
         and result["waits"]["daily"]["native_exit"] == 1 and not result["business"]
         and result["shared_fd_closed"] and not result["formal_write"]
         and "pin_path_or_budget" in checked(failed["producer_preflight.log"]).read_text()
         and not any((old_owner / name).exists() for name in ("state", "outputs"))
         and not (old_job / "MONTH_DISPATCH.json").exists(),
         "ORIGINAL_REFUSAL_OR_EMPTY_OUTPUT_UNPROVED")
    original_day = read_pin(read_pin(pin(HERE.parent / "RESULT.json"))["daily"])["ownership"]["absent_historical_owner"]
    need(not os.path.lexists(original_day), "DAY_HISTORICAL_OWNER_APPEARED")
    sys.path.insert(0, str(MONTHLY / "wave2"))
    from resume_monthly import historical_paths
    need(not any(os.path.lexists(p) for p in historical_paths(MONTH))
         and not list(MONTHLY.glob(f"wave*/{MONTH}")), "MONTH_HISTORICAL_OWNER_APPEARED")
    need(not observed_openers(Path(c["month"]["private_lock"])), "MONTH_ORIGINAL_PRIVATE_LEASE_BUSY")


def audit(case, full=False):
    c, digest, sources, daily, _, monthly, _, _ = case
    need(lock_stat(REAL_LOCK) == c["shared_lock"], "PRODUCTION_LOCK_PATH_DRIFT")
    need(lock_stat(Path(c["month"]["private_lock"])) != c["shared_lock"], "MONTH_PRIVATE_LOCK_CONFLICT")
    _, _, available = runtime(c["installed"])
    callbacks = engine(sources)
    resources(c, available)
    if full:
        for ref in daily + monthly:
            checked(ref)
    old_month = c["month"] | {"owner": str(Path(c["month"]["node"]["path"]).parent)}
    old_root = Path(old_month["owner"])
    preview = c | {"month": old_month | {"state": str(old_root / "native_state"),
                                         "output": str(old_root / "runs" / MONTH)}}
    original = rebind(callbacks.month_preflight, CONTRACT=old_root.parent / "MONTH_CONTROL.json")
    gate = original(preview, body_hash=False)
    monthly_plan = read_pin(read_pin(sources["month_control"])["native_empty_plan"])
    day = read_pin(sources["daily_preflight"])
    day_plan = day["original_plan"]["installed_exit"]
    original_day_exit = read_pin(day["original_plan"]["original"]["dry_runs"]["exact_registry"]["exit"])
    original_day = read_pin(original_day_exit["launch"]) | {"stdout": original_day_exit["log"]}
    plans = {}
    for role, record, scope in (("daily_original", original_day, DAY), ("daily_installed", day_plan, DAY),
                                ("monthly_installed", monthly_plan, MONTH)):
        argv = record["argv"]
        expected = read_pin(record["stdout"])
        need(argv[-1] == "plan" and expected["dry_run"], "ONLY_ORIGINAL_READ_ONLY_PLAN")
        with_root = record.get("cwd") or Path(argv[5]).parent
        completed = subprocess.run(argv, cwd=with_root, capture_output=True, text=True, timeout=30, check=False)
        observed = json.loads(completed.stdout)
        need(completed.returncode == 0 and observed == expected and observed["tasks"][0]["id"] == scope,
             "ORIGINAL_READ_ONLY_PLAN_REPLAY " + role)
        plans[role] = {"argv": argv, "returncode": completed.returncode, "output": observed}
    return dict(pair=PAIR, contract_sha256=digest, inputs=sources, monthly_original_gate=gate,
                native_plan_replays=plans, disk_free_bytes=shutil.disk_usage(HERE).free, memory_available_bytes=available(),
                checked_input_hashes=len(daily + monthly) if full else 0,
                observed_openers=observed_openers(REAL_LOCK),
                fiscal_present={str(p.relative_to(FHOME)): p.is_file() for p in (
                    FRUN / "compute.exit.json", FRUN / "check.exit.json", FHOME / "VERIFICATION.json",
                    FBOARD / "WAIT.json", FBOARD / "SAME_INODE_RELEASE.json")},
                formal_candidates=[str(p) for p in FHOME.parent.rglob("FORMAL_ACCEPTANCE.json")],
                production_lock_opened=False, production_started=False)


def run_pair(case, job, stop, formal, seconds, identity, available):
    c, digest, sources, daily, _, monthly, _, _ = case
    callbacks = engine(sources)
    fresh(case)
    preliminary = fiscal_gate.validate(case, formal, identity, observed_openers(REAL_LOCK))
    resources(c, available)
    pid = os.getpid()
    request = dict(pid=pid, identity=list(identity(pid)), contract_sha256=digest, pair=PAIR, at=now())
    req_ref = seal(job / "REQUEST.json", request)
    print(json.dumps({"request": req_ref}), flush=True)
    waiting = time.monotonic() + seconds
    marker = job / "JOINT_SLOT.sha256"
    while not marker.is_file():
        need(not stop and time.monotonic() < waiting, "JOINT_SLOT_NOT_SUPPLIED")
        time.sleep(.2)
    slot_ref = pin(job / "JOINT_SLOT.json")
    need(marker.read_text().strip() == slot_ref["sha256"], "JOINT_SLOT_PIN")
    slot = read_pin(slot_ref)
    binding = slot_binding(req_ref, request, formal, c["shared_lock"])
    check_slot = lambda: verify_slot(read_pin(slot_ref), binding, pid, identity(pid), preliminary,
                                     datetime.now(timezone.utc))
    deadline = check_slot()
    adjusted = {}

    def start_day(fd, acquisition):
        a = read_pin(acquisition)
        need({k:a[k] for k in ("device", "inode")} ==
             {k:c["shared_lock"][k] for k in ("device", "inode")} and lock_stat(REAL_LOCK) == c["shared_lock"],
             "PAIR_LOCK_WRONG_INODE")
        need(fiscal_gate.validate(case, formal, identity, observed_openers(REAL_LOCK)) == preliminary,
             "FISCAL_READBACK_CHANGED")
        fresh(case)
        for ref in daily + monthly:
            checked(ref)
        resources(c, available)
        check_slot()
        need(not stop, "PAIR_STOP_BEFORE_ISSUE")
        claim = issued(CLAIM, dict(request=req_ref, slot=slot_ref, actual_acquisition=acquisition,
                                   fiscal=preliminary, pair=PAIR, at=now()))
        BRANCHES.mkdir()
        ticket = seal(job / "DAILY_DISPATCH.json", dict(claim=claim, fd=fd, slot=slot_ref, acquisition=acquisition))
        return [str(PY), "-I", "-B", "-u", str(HERE / "native.py"), "daily", str(job), ticket["sha256"]], deadline

    def start_month(fd, acquisition, day_launch, day_plan):
        check_slot()
        resources(c, available)
        actual = installed_month(case, create=True)
        callbacks.month_preflight(actual, body_hash=False)
        adjusted.update(actual)
        ticket = seal(job / "MONTH_DISPATCH.json", dict(claim=pin(CLAIM), fd=fd, slot=slot_ref, acquisition=acquisition,
                      daily_launch=day_launch, daily_plan=day_plan))
        return [str(PY), "-I", "-B", "-u", str(HERE / "native.py"), "month", str(job), ticket["sha256"]], deadline

    return callbacks.joined(job, REAL_LOCK, identity, stop, start_day,
        lambda child: callbacks.final_daily_plan(c, child), start_month,
        lambda role, settled, plan: callbacks.collect_real(c if role == "daily" else adjusted, role, settled, plan),
        deadline, synthetic=False)


def dispatch(args, job):
    """Record the actual OS wait for the pair controller child."""
    need(job.is_dir() and not CLAIM.exists(), "PAIR_ALREADY_ISSUED")
    cmd = [str(PY), "-I", "-B", "-u", str(HERE / "controller.py"), "parent", "--job", args.job,
           "--formal", str(args.formal), "--formal-sha256", args.formal_sha256,
           "--contract-sha256", args.contract_sha256, "--wait-seconds", str(args.wait_seconds)]
    out, err = job / "parent.stdout", job / "parent.stderr"
    with out.open("xb") as stdout, err.open("xb") as stderr:
        child = subprocess.Popen(cmd, stdout=stdout, stderr=stderr)
        try:
            launch = seal(job / "LAUNCH.json", dict(pid=child.pid, dispatcher_pid=os.getpid(), argv=cmd, at=now()))
            status = child.wait()
        except (OSError, ValueError, KeyboardInterrupt) as error:
            child.terminate()
            status = child.wait()
            launch = locals().get("launch")
            print(str(error), file=sys.stderr)
    reply = job / "RESULT.json"
    result = pin(reply) if reply.is_file() else None
    waited = seal(job / "WAIT.json", dict(source="ACTUAL_PARENT_WAIT", native_exit=status, pid=child.pid, at=now(),
                launch=launch, controller_result=result, stdout=pin(out), stderr=pin(err)))
    print(json.dumps(waited))
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("audit", "check-fiscal", "dispatch", "parent", "slot-binding"))
    parser.add_argument("--job")
    parser.add_argument("--formal", type=Path)
    parser.add_argument("--formal-sha256")
    parser.add_argument("--contract-sha256")
    parser.add_argument("--wait-seconds", type=int, default=120)
    parser.add_argument("--hash-inputs", action="store_true")
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "USE_ISOLATED_PYTHON_I_B")
    case = contract()
    if args.mode == "audit":
        print(json.dumps(audit(case, args.hash_inputs), ensure_ascii=False))
        return 0
    need(args.formal and args.formal.is_absolute() and args.formal_sha256 and args.contract_sha256 == case[1],
         "PINNED_FORMAL_AND_CONTRACT_REQUIRED")
    formal = pin(args.formal)
    need(formal["sha256"] == args.formal_sha256, "FORMAL_RECEIPT_DIGEST")
    c = case[0]
    _, identity, available = runtime(c["installed"])
    gate = fiscal_gate.validate(case, formal, identity, observed_openers(REAL_LOCK))
    if args.mode == "check-fiscal":
        print(json.dumps(gate, ensure_ascii=False))
        return 0
    need(args.job and 1 <= args.wait_seconds <= 900, "EXACT_JOB_AND_WAIT")
    job = open_job(args.job)
    if args.mode == "slot-binding":
        req = pin(job / "REQUEST.json")
        body = read_pin(req)
        need(body["pair"] == PAIR and body["contract_sha256"] == case[1] and
             identity(body["pid"]) == tuple(body["identity"]), "REQUEST_PARENT_OR_CONTRACT")
        print(json.dumps(slot_binding(req, body, formal, c["shared_lock"]), ensure_ascii=False))
        return 0
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "MAIN_CONTROLLER_CHAT_ONLY")
    if args.mode == "dispatch":
        fresh(case)
        RUNS.mkdir(exist_ok=True)
        job.mkdir()
        return dispatch(args, job)
    launch_path = job / "LAUNCH.json"
    until = time.monotonic() + 4
    while not launch_path.is_file() and time.monotonic() < until:
        time.sleep(.02)
    launch = read(launch_path)
    need(launch["pid"] == os.getpid() and launch["dispatcher_pid"] == os.getppid(), "USE_ORIGINAL_PARENT_WAIT")
    stop = []
    for sig in SIGNALS:
        signal.signal(sig, lambda code, _frame: stop.append(code))
    return run_pair(case, job, stop, formal, args.wait_seconds, identity, available)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(75)

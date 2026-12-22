"""Route the two admitted branches through their original native A and B."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from controller import RUNS, engine, installed_month
from contract import (CLAIM, DAY, DAY_OUT, DAY_OWNER, DAY_RESULT, FROZEN, HERE, LANES, MONTH, MONTHLY, MONTH_OWNER,
                      PAIR, PY, REAL_LOCK, checked, contract, load, lock_stat, need, pin, read, read_pin, rebind)
from fiscal_gate import timestamp
from pair_parent import SIGNALS, runtime, seal

DAILY_SOURCE = LANES / "daily6/wave3/run50.py"


def daily_runner(formal=None, queue=None):
    runner = load("_wave29_daily_original", DAILY_SOURCE)
    runner.HERE = DAY_OWNER
    runner.RUN, runner.ORACLE, runner.OUTPUT = DAY_OWNER, DAY_OWNER / "oracle", DAY_OUT
    runner.PREP, runner.TASK, runner.KEYS, runner.SAMPLES = FROZEN, DAY, 57936, 72
    if formal is not None:
        def formal_readback():
            for k in ("events", "progress", "index"):
                checked(formal[k])
            return dict(previous_event=queue["previous_event"], queue=queue["original_queue"],
                        current_earliest=DAY, axis=queue["axis"], formal_books=formal)
        runner.formal_readback = formal_readback
    return runner


def authorize(role, job, digest):
    need(job.is_absolute() and job.resolve() == job and job.parent == RUNS, "NATIVE_REQUIRES_CONTROLLER_JOB")
    path = job / f"{role.upper()}_DISPATCH.json"
    ref = pin(path)
    need(ref["sha256"] == digest, "NATIVE_TICKET_DIGEST")
    ticket = read_pin(ref)
    claim = read_pin(ticket["claim"])
    slot = read_pin(ticket["slot"])
    c, exact, sources, *_ = case = contract()
    native, identity, _ = runtime(c["installed"])
    need(ticket["claim"] == pin(CLAIM) and claim["pair"] == slot["pair"] == PAIR
         and claim["slot"] == ticket["slot"] and claim["actual_acquisition"] == ticket["acquisition"]
         and slot["contract_sha256"] == exact and claim["request"] == slot["request"], "NATIVE_EXACT_ISSUED_SLOT")
    parent = os.getppid()
    need(slot["controller_pid"] == parent and identity(parent) == tuple(slot["controller_identity"]),
         "NATIVE_WRONG_ACTUAL_PARENT")
    need(timestamp(slot["start_at"]) <= datetime.now(timezone.utc) < timestamp(slot["end_at"]), "NATIVE_SLOT_EXPIRED")
    a = read_pin(ticket["acquisition"])
    fd = ticket["fd"]
    info = os.fstat(fd)
    lock = c["shared_lock"]
    need(a["pid"] == parent and a["fd"] == fd and a["lock"] == lock["path"]
         and (info.st_dev, info.st_ino) == (a["device"], a["inode"]) == (lock["device"], lock["inode"])
         and lock_stat(REAL_LOCK) == lock, "NATIVE_WRONG_INHERITED_DESCRIPTOR")
    from pipeline import inherited_production_lease
    need(inherited_production_lease(fd, REAL_LOCK, Path(c[role]["state"])) == fd, "NATIVE_LEASE_NOT_HELD")
    return ticket, slot, claim, case, native, fd


def daily(authorized):
    _, slot, claim, case, _, fd = authorized
    c, _, _, _, inputs, _, _, queue = case
    lock = c["shared_lock"]
    runner = daily_runner(claim["fiscal"], queue["daily"])
    day_core = load("_wave29_original_daily_hooks", checked(case[2]["daily_hook_engine"]))
    DAY_OWNER.mkdir()
    admission = DAY_OWNER / "ADMISSION.json"
    seal(admission, dict(task=DAY, pid=os.getpid(), fd=fd, device=lock["device"], inode=lock["inode"],
                        slot=claim["slot"], formal=claim["fiscal"], at=runner.now()))
    plan_ref = read(FROZEN / "READY.json")["first_bucket_plan"]
    with (DAY_OWNER / "entry.py").open("x") as f:
        f.write(runner.exact_entry(plan_ref))
    policy = DAY_OWNER / "policy.json"
    runner.write(policy, runner.make_registry())
    early = DAY_OWNER / "config.control-plan.json"
    runner.write(early, runner.configure(inputs))
    code, log, _ = runner.native_phase("control_plan", runner.command(early, policy, "plan"), timeout=60)
    task, = read(log)["tasks"]
    need(code == 0 and (task["id"], task["resume_policy"]) == (DAY, "fresh_only"), "DAILY_CONTROL_PLAN_DENIED")
    prepare = rebind(runner.prepare_native_config, __file__=__file__)
    config = prepare({"exact_policy": pin(policy)}, fd)
    argv = rebind(day_core.installed_argv, RUN=DAY_OWNER)
    code, log, _ = runner.native_phase("installed_final_plan", argv(c, config, "plan"), timeout=60)
    installed = read(log)
    need(code == 0 and installed["dry_run"]
         and installed["tasks"] == read(DAY_OWNER / "native/production_plan.log")["tasks"], "DAILY_INSTALLED_PLAN_DRIFT")
    remaining = (timestamp(slot["end_at"]) - datetime.now(timezone.utc)).total_seconds()
    need(remaining > 0, "DAILY_EXPIRED_BEFORE_SCHEDULER")
    code, _, terminal = runner.native_phase("scheduler", argv(c, config, "run", fd, REAL_LOCK),
                                            lease=fd, timeout=remaining)
    need(code == 0, "DAILY_NATIVE_SCHEDULER_FAILED")
    return seal(DAY_RESULT, runner.verified_result(config, terminal, admission))


def oracle(phase, fd):
    runner = daily_runner()
    proof = read(DAY_OWNER / "ADMISSION.json")
    need(proof["pid"] == os.getppid() and proof["fd"] == fd and proof["task"] == DAY
         and read_pin(pin(CLAIM))["slot"] == proof["slot"], "ORIGINAL_ORACLE_PARENT_REQUIRED")
    need(runner.same_lock(fd) == {k: proof[k] for k in ("device", "inode")}, "ORACLE_INODE")
    source = load("_wave29_daily_original_oracle", runner.S.FROZEN / "oracle_job.py")
    project, expected = source.bind(runner.ORACLE)
    base = runner.ORACLE
    if phase == "projection":
        return project.materialize(pin(FROZEN / "PROJECTION_SCOPE.json"), base / "PROJECTION.json")
    need(phase == "expected", "ORIGINAL_ORACLE_PHASE")
    return expected.calculate(pin(base / "PROJECTION.json"), pin(base / "EXPECTED_SCOPE.json"),
                              base / "EXPECTED_CANDIDATE.json")


def month(job, authorized):
    ticket, slot, _, case, native, fd = authorized
    c = installed_month(case)
    m = c["month"]
    callbacks = engine(case[2])
    launched = read_pin(ticket["daily_launch"])
    need(launched["parent"] == os.getppid() and launched["pid"] == ticket["daily_plan"]["parent_pid"]
         and ticket["daily_plan"] == callbacks.final_daily_plan(c, launched["pid"]), "MONTH_DAILY_ACTUAL_PREPARATION")
    callbacks.month_preflight(c, body_hash=False)
    node = read_pin(m["node"])
    root, state, out = MONTH_OWNER, Path(m["state"]), Path(m["output"])
    private = os.open(m["private_lock"], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(private, "rb"):
        st = os.fstat(private)
        need(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and (st.st_dev, st.st_ino) !=
             (c["shared_lock"]["device"], c["shared_lock"]["inode"]), "MONTH_DISTINCT_PRIVATE_INODE")
        fcntl.flock(private, fcntl.LOCK_EX | fcntl.LOCK_NB)
        callbacks.month_preflight(c, body_hash=False)
        seal(job / "MONTH_PRIVATE_LOCK.json", dict(pid=os.getpid(), fd=private, device=st.st_dev, inode=st.st_ino))
        (root / "scratch").mkdir()
        os.environ["TMPDIR"] = str(root / "scratch")
        for sig in SIGNALS:
            signal.signal(sig, native.stop)
        for phase in ("compute", "check"):
            control = root / f"{phase}-001-control"
            control.mkdir()
            native.ID, native.HERE, native.ATTEMPT = MONTH, control, 1
            remaining = (timestamp(slot["end_at"]) - datetime.now(timezone.utc)).total_seconds()
            need(remaining > 0, "MONTH_PHASE_EXPIRED")
            receipt = native.phase(state, node, phase, private, mode="fresh", timeout_seconds=min(3600, remaining),
                                   production_lease_fd=fd, production_lease_path=REAL_LOCK)
            if phase == "check":
                native.checked_receipt(receipt, node)
        sys.path.insert(0, str(MONTHLY / "wave2"))
        from finalize import exit_readback
        original = load("_wave29_original_month_receipt", checked(c["receipt_code"]["worker"]))
        values = dict(doc=read, pin=pin, checked=checked, need=need, save=seal, note=lambda *a, **kw: None,
                      exit_readback=exit_readback, RUN=root, OUT=out, NODE=Path(m["node"]["path"]),
                      READSET=Path(m["year_readset"]["path"]), ATTEMPTS=state / "attempts" / MONTH,
                      SCOPE=MONTH, YEAR=2019, BUCKET=31)
        original.retained_verifier(checked(c["receipt_code"]["frozen_verify"]), values)["verify"]()
        return pin(root / "VERIFIED.json")


def main():
    role, name, digest = sys.argv[1:]
    if role == "oracle":
        result = oracle(name, int(digest))
    else:
        need(role in ("daily", "month"), "EXACT_BRANCH_ROLE")
        path = Path(name)
        authorized = authorize(role, path, digest)
        result = daily(authorized) if role == "daily" else month(path, authorized)
    print(json.dumps(result, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()

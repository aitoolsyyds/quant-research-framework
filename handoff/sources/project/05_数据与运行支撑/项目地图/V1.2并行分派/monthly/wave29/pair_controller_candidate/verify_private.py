"""Rehearse the actual pair engine and receipt validators on a private inode."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import controller as ctrl
from contract import HERE, FISCAL, PERIODS, PAIR, MONTH, DAY, contract, lock_stat, need, pin, read, rebind
from fiscal_gate import COUNTS, TOTALS, validate_formal, validate_native
from pair_parent import runtime


def refuse(fn, expected):
    try:
        fn()
    except (ValueError, OSError) as error:
        need(expected in str(error), f"WRONG_REFUSAL {error}")
        return str(error)
    raise AssertionError("EXPECTED_REFUSAL " + expected)


def fixture(root, lock, moment):
    # These dictionaries model receipts and are never written to the original source paths.
    def at(offset):
        return (moment + timedelta(seconds=offset)).isoformat()
    ref = {"sha256": "test-only-fixture"}
    launch_ref = {"synthetic": "parent_launch"}
    order = {"synthetic": "order"}
    code = {"path": str(root / "synthetic_only.py")}
    launch = dict(pid=101, identity=[101, "synthetic"], scope=FISCAL, source="ACTUAL_CHILD_LAUNCH",
                  argv=["test-python", "-B", "-u", code["path"]], staged=ref, order=order, at=at(-16))
    admission = dict(pid=101, parent_identity=launch["identity"], code=code, staged=ref, at=at(-15),
                     lock_device=lock["device"], lock_inode=lock["inode"],
                     predecessors={"controller_order_receipt": order})
    wait = dict(scope=FISCAL, pid=101, source="ACTUAL_PARENT_WAIT", native_exit=0, launch=launch_ref, at=at(-8))
    proof = dict(scope=FISCAL, at=at(-9), shared_lock=lock, verification_published_under_shared_flock=True,
                 status="PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK", staged=ref,
                 keys=COUNTS[0], prespecified_samples=COUNTS[1], prespecified_differences=0, native={})
    children = {}
    for i, phase in enumerate(("compute", "check")):
        pid = 102 + i
        source = {"synthetic": phase + "_launch"}
        proof["native"][phase] = dict(pid=pid, ppid=101, pgid=pid, start_identity="synthetic", launch=source, exit_code=0)
        children[phase] = [
            dict(pid=pid, argv=[*launch["argv"], "child", phase], at=at(-14 + i * 2)),
            dict(pid=pid, ppid=101, staged_sha256=ref["sha256"], inherited_lock_device=lock["device"],
                 inherited_lock_inode=lock["inode"]),
            dict(pid=pid, launched=source, source="OWN_SUBPROCESS_WAIT", exit_code=0, at=at(-13 + i * 2))]
    release = lock | dict(source="EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", acquired=True, closed=True,
                          acquired_at=at(-7), closed_at=at(-6))
    terminal = dict(scope=FISCAL, parent_exit_code=0, production_verification=ref, parent_actual_wait=ref,
                    published_under_same_inode=lock)
    receipt = dict(status="PASS_FISCAL_201902_201903_OFFICIAL", scope=FISCAL, task=FISCAL, at=at(-3),
                   keys_this_pair=COUNTS[0], samples_this_pair=COUNTS[1], official_months=TOTALS[0],
                   official_keys=TOTALS[1], repeat_added=0)
    submitted = dict(task_id=FISCAL, months=dict.fromkeys(PERIODS), structure_keys=COUNTS[0],
                     prespecified_numeric_cases=COUNTS[1], recovery={"verification": ref})
    event = dict(periods=PERIODS, accepted_keys=TOTALS[1], added_keys=COUNTS[0], prespecified_numeric_cases=COUNTS[1],
                 standalone_recovery={"verification": ref}, at=at(-4))
    slot = dict(pair=PAIR, controller_pid=os.getpid(), controller_identity=[os.getpid(), "synthetic"],
                start_at=at(-2), end_at=at(15), shared_lock=lock)
    return ([lock, launch_ref, launch, admission, wait, children, proof, release],
            [receipt, terminal, submitted, [event], ref, ref, ref, lock, wait["at"]], slot, release)


def run():
    case = contract()
    callbacks = ctrl.engine(case[2])
    _, identity, _ = runtime(case[0]["installed"])
    from pipeline import inherited_production_lease
    root = Path(tempfile.mkdtemp(prefix="private-rehearsal-", dir=HERE))
    from native import daily_runner
    runner = daily_runner()
    daily_source = runner.exact_entry(case[2]["daily_plan"])
    day_task, = runner.configure(case[4])["tasks"]
    need(DAY in daily_source and day_task["id"] == DAY and day_task["max_attempts"] == 1
         and day_task["resume_policy"] == "fresh_only", "DAILY_REBOUND_CONTROL")
    private_owner = root / MONTH
    c = case[0]
    private_month = c["month"] | {"owner": str(private_owner), "state": str(private_owner / "native_state"),
                                  "output": str(private_owner / "runs" / MONTH)}
    rebased = rebind(ctrl.installed_month, MONTH_OWNER=private_owner)(
        (c | {"month": private_month}, *case[1:]), create=True)
    node = read(rebased["month"]["node"]["path"])
    need(node["task"]["max_attempts"] == 1 and node["task"]["resume_policy"] == "checkpoint"
         and not Path(private_month["state"]).exists() and not Path(private_month["output"]).exists(),
         "MONTH_FROZEN_FIRST_ATTEMPT_CHANGED")
    preview = rebind(callbacks.month_preflight, CONTRACT=root / "private-contract.json")(rebased, body_hash=False)
    path = root / "private.lock"
    path.touch(exist_ok=False)
    lock = lock_stat(path)
    clock = datetime.now(timezone.utc)
    a, f, slot, release = fixture(root, lock, clock)
    def native(args, openers=()):
        return validate_native(*args, lambda pid: None, openers)
    native(a)
    validate_formal(*f)
    predecessor = {"closed_at": release["closed_at"], "posted_at": f[0]["at"]}
    binding = {key: value for key, value in slot.items() if key not in ("start_at", "end_at")}
    def verify(s, live=os.getpid()):
        return ctrl.verify_slot(s, binding, live, tuple(slot["controller_identity"]), predecessor, clock)
    deadline = verify(slot)
    refused = {}
    wrong = deepcopy(a)
    wrong[4]["pid"] = 199
    refused["wrong_fiscal_parent"] = refuse(lambda: native(wrong), "FISCAL_ACTUAL_PARENT_WAIT")
    wrong = deepcopy(a)
    wrong[5]["check"][2]["exit_code"] = 1
    refused["failed_B"] = refuse(lambda: native(wrong), "FISCAL_ORIGINAL_NATIVE_WAIT")
    wrong = deepcopy(a)
    wrong[7]["inode"] += 1
    refused["wrong_inode"] = refuse(lambda: native(wrong), "FISCAL_SAME_INODE_REQUIRED")
    wrong = deepcopy(a)
    wrong[7]["closed"] = False
    refused["no_exclusive_close"] = refuse(lambda: native(wrong), "FISCAL_RELEASE_REQUIRED")
    refused["father_still_holds"] = refuse(lambda: native(a, [101]), "FISCAL_RELEASE_REQUIRED")
    wrong_formal = deepcopy(f)
    wrong_formal[2]["months"] = {"201812": None, "201901": None}
    refused["wrong_fiscal_months"] = refuse(lambda: validate_formal(*wrong_formal), "FISCAL_OFFICIAL_INDEX_SCOPE")
    wrong_formal = deepcopy(f)
    wrong_formal[3] *= 2
    refused["second_formal_event"] = refuse(lambda: validate_formal(*wrong_formal), "FISCAL_EXACTLY_ONE_FORMAL_EVENT")
    refused["wrong_monthly_scope"] = refuse(lambda: verify(slot | {"pair": [PAIR[0], "month61.43.2015"]}), "EXACT_SIGNED_PAIR_BINDING")
    refused["wrong_live_pair_parent"] = refuse(lambda: verify(slot, -1), "WRONG_LIVE_PAIR_PARENT")
    refused["expired_slot"] = refuse(lambda: verify(slot | {"end_at": clock.isoformat()}), "PAIR_EXPIRED_OR_PREMATURE_SLOT")
    refused["premature_slot"] = refuse(lambda: verify(slot | {"start_at": release["acquired_at"]}), "PAIR_EXPIRED_OR_PREMATURE_SLOT")
    issued = root / "private-issue.json"
    def claim(value):
        try:
            return ctrl.issued(issued, {"writer": value})
        except ValueError as error:
            return str(error)
    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, (1, 2)))
    need(claims.count("PAIR_ALREADY_ISSUED") == 1 and read(issued)["writer"] in (1, 2), "CLAIM_RACE")
    refused["duplicate_signing"] = refuse(lambda: ctrl.issued(issued, {"writer": 3}), "PAIR_ALREADY_ISSUED")

    with path.open("rb") as f:
        refused["inherited_but_unlocked"] = refuse(lambda: inherited_production_lease(f.fileno(), path, root / "state"),
                                                    "PRODUCTION_LEASE_WAS_NOT_HELD")
    worker = root / "private_worker.py"
    worker.write_text("""import fcntl, json, os, pathlib, sys, time
path, role, fd, mode = sys.argv[1:]
folder = pathlib.Path(path)
held = os.fstat(int(fd))
fcntl.flock(int(fd), fcntl.LOCK_EX | fcntl.LOCK_NB)
if role == 'daily' and mode == 'prep_failed':
    raise SystemExit(12)
if role == 'daily':
    (folder / 'synthetic_ready').write_text(str(os.getpid()))
    time.sleep(.2)
if role == 'month' and mode == 'month_failed':
    raise SystemExit(19)
(folder / (role + '.only')).write_text(json.dumps({'role':role,'device':held.st_dev,'inode':held.st_ino}))
""")
    scenarios = {}
    for mode in ("success", "prep_failed", "month_failed", "lock_busy"):
        job = root / mode
        job.mkdir()
        def command(role, fd):
            return [sys.executable, "-I", "-B", str(worker), str(job), role, str(fd), mode], deadline
        def probe(pid):
            path = job / "synthetic_ready"
            return {"pid": pid} if path.is_file() and path.read_text() == str(pid) else None
        def collect(role, settled, plan):
            body = read(job / f"{role}.only")
            need(body == {"role": role, "device": lock["device"], "inode": lock["inode"]}, "PRIVATE_INHERITED_INODE")
            return pin(job / f"{role}.only")
        if mode == "lock_busy":
            blocker = subprocess.Popen([sys.executable, "-I", "-B", "-c",
                "import fcntl,sys; f=open(sys.argv[1],'rb'); fcntl.flock(f,fcntl.LOCK_EX); print('held',flush=True); sys.stdin.read()",
                str(path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            need(blocker.stdout.readline().strip() == "held", "PRIVATE_BLOCKER_DID_NOT_GRAB_LOCK")
        try:
            code = callbacks.joined(job, path, identity, [], lambda fd, _: command("daily", fd),
                probe, lambda fd, *_: command("month", fd), collect, deadline, synthetic=True)
        finally:
            if mode == "lock_busy":
                blocker.communicate(timeout=5)
        body = read(job / "RESULT.json")
        expected = {"success": {"daily": 0, "month": 0}, "prep_failed": {"daily": 12},
                    "month_failed": {"daily": 0, "month": 19}, "lock_busy": {}}[mode]
        need({role: wait["native_exit"] for role, wait in body["waits"].items()} == expected
             and (code == 0) == (mode == "success") and body["shared_fd_closed"], "PRIVATE_OUTCOME " + mode)
        with path.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            info = os.fstat(held.fileno())
            need((info.st_dev, info.st_ino) == (lock["device"], lock["inode"]), "PRIVATE_RELEASE_WRONG_INODE")
        scenarios[mode] = {"result": pin(job / "RESULT.json"), "actual_subprocess_exits": expected,
                           "same_device_inode_reacquired_and_closed": True}
    return dict(status="PASS_PRIVATE_REHEARSAL", synthetic_predecessor_receipts=True, private_lock=lock,
                production_started=False, real_fiscal_terminal_fabricated=False, refusal_cases=refused,
                scenarios=scenarios, real_input_contract_sha256=case[1],
                original_rebound_controls={"daily_task": day_task["id"], "monthly_task": node["task"]["id"],
                                           "monthly_native_gate": preview})


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False))

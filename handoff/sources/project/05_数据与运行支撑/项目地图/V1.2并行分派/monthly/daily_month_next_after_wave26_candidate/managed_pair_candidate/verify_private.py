"""Rehearse the original dispatcher, branch plans, waits and release in a private owner."""
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import fcntl
from io import StringIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import contract as C
import controller as A
import fiscal_gate as G
import release as R

META = HERE.parent / "HANDOFF.json"


def seal(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False))
    return C.pin(path)


def refused(call, expected, typ=ValueError):
    try:
        call()
    except typ as exc:
        assert expected in str(exc), str(exc)
        return str(exc)
    raise AssertionError("private boundary was not refused:" + expected)


def sandbox(folder):
    def audit(event, args):
        if event.startswith("socket."):
            raise PermissionError("PRIVATE_NETWORK_FORBIDDEN")
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            assert path.suffix != ".lock" or path.is_relative_to(folder), "PRIVATE_NO_SHARED_LOCK_OPEN"
            if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
                assert path.is_relative_to(folder) or path == Path(os.devnull), path
        if event == "subprocess.Popen" and isinstance(args[1], list):
            argv = args[1]
            if len(argv) > 3 and str(argv[0]) == sys.executable and "-c" not in argv:
                index = next((i for i, part in enumerate(argv) if str(part).endswith(".py")), None)
                if index is not None:
                    assert Path(argv[index]).is_relative_to(folder), argv
    sys.addaudithook(audit)


def scope_contract(folder):
    folder.mkdir()
    meta = C.read(META)
    branches = folder / "branches"
    day, month = (branches / scope for scope in C.PAIR)
    branches.mkdir()
    for name in C.CODE:
        shutil.copyfile(HERE / name, folder / name)
    prior_home = folder / "private-fiscal" / "attempt-001"
    fake_formal = seal(prior_home.parent / "adoption_candidate/FORMAL_ACCEPTANCE.json", {"fixture": True})
    fake_custody = seal(folder / "PREDECESSORS.json", {"fixture": True})
    seal(folder / "PAIR_INPUTS.json", {
        "pair": C.PAIR, "source_controller": C.ISSUER, "daily": meta["daily"]["proof"], "monthly": meta["month"]["proof"],
        "queue_scan": meta["original_queue"], "original_pair_release": meta["original_interface"]["engine_release"],
        "wave26_launcher": C.pin(HERE.parents[2] / "fiscal/wave26_next_frozen_candidate/managed.py"), "custody": fake_custody,
        "resources": {"rss": 3 << 30, "threads": 4, "output_bytes": 128 << 20, "disk_reserve": 8 << 30},
        "fiscal": {"shared_lock": meta["original_production_inode"], "refs": {"fixture": fake_formal}},
    })
    mapped = C.rebind(C.contract, HERE=folder, DAY_OWNER=day, DAY_OUT=day/"outputs/real_first", MONTH_OWNER=month, FHOME=prior_home)
    case = mapped()
    c, digest, _, _, _, _, _, _ = case
    assert c["pair"] == C.PAIR and c["daily"]["owner"] == str(day) and c["month"]["owner"] == str(month)
    assert (c["daily"]["keys"], c["daily"]["samples"], c["month"]["keys"], c["month"]["samples"]) == (69306, 72, 27267, 1464)
    A.runtime(c["installed"])
    updated = C.rebind(A.installed_month, HERE=folder, MONTH_OWNER=month)(case, create=True)
    month_plan = C.read_pin(updated["month"]["node"])
    assert month_plan["task"]["id"] == C.MONTH and month_plan["task"]["outputs"] == [str(month/"runs"/C.MONTH)]
    assert month_plan["task"]["command"][-4:] == [str(folder/"month_adapter.py"), str(month), "compute", C.MONTH]
    assert month_plan["task"]["check_command"][-2:] == ["check", C.MONTH]
    assert C.rebind(A.installed_month, HERE=folder, MONTH_OWNER=month)(case) == updated
    return {"contract_sha": digest, "pair": C.PAIR, "original_month_node_rebind_repeated": True,
            "original_case_bound_keys_and_samples": [69306,72,27267,1464]}


def predecessor_checks(folder):
    scope = G.FISCAL
    t = datetime.now(timezone.utc)
    marks = [(t + timedelta(seconds=i)).isoformat() for i in range(5)]
    lock = {"path": str(folder/"unit.lock"), "device": 21, "inode": 99}
    wave = {"status": "ACTUAL_WAVE26_FORMAL128_AND_RELEASE_OBSERVED", "counts": [128, 49305672],
            "actual_native_wait": "WAIT", "actual_native": "NATIVE", "post_wait": "POST", "same_inode_release": "SAME"}
    final = {"scope": scope, "status": "WAVE26_FISCAL128_READBACK", "post_wait": "POST",
             "native_readback": "NATIVE", "same_inode_release": "SAME", "at": marks[4]}
    wait = {"scope": scope, "source": "ACTUAL_PARENT_WAIT", "native_exit": 0, "at": marks[0]}
    native = {"scope": scope, "parent_actual_wait": "WAIT", "release": "SAME", "published_under_same_inode": lock}
    release = lock | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "closed": True, "acquired": True,
                      "native_parent_wait": "WAIT", "acquired_at": marks[1], "closed_at": marks[2]}
    G.wave26_contract(wave, final, native, wait, release, lock)
    reason = "EXACT_ACTUAL_FISCAL128_AND_SAME_INODE_REQUIRED"
    refused(lambda: G.wave26_contract(wave | {"counts":[126,48521592]}, final, native, wait, release, lock), reason)
    refused(lambda: G.wave26_contract(wave, final | {"post_wait":"COPIED_126"}, native, wait, release, lock), reason)
    refused(lambda: G.wave26_contract(wave, final, native, wait | {"native_exit":False}, release, lock), reason)
    refused(lambda: G.wave26_contract(wave, final, native, wait | {"native_exit":9}, release, lock), reason)
    refused(lambda: G.wave26_contract(wave, final, native, wait, release | {"inode":100}, lock), reason)
    refused(lambda: G.wave26_contract(wave, final, native, wait, release | {"closed_at":marks[0]}, lock),
            "FISCAL128_CLOSE_AND_FORMAL_WAIT_ORDER_DRIFT")
    slot = {"controller_pid": 44, "controller_identity":[44,"fixture"]}
    predecessor = {"closed_at": marks[2], "posted_at": marks[4], "fiscal128_closed_at": marks[2]}
    permit = slot | {"start_at": marks[4], "end_at": (t+timedelta(minutes=10)).isoformat()}
    assert A.verify_slot(permit, slot, 44, (44,"fixture"), predecessor, t+timedelta(seconds=5)) > 0
    refused(lambda: A.verify_slot(permit | {"start_at":marks[3]}, slot, 44, (44,"fixture"), predecessor,
                                  t+timedelta(seconds=5)), "PAIR_EXPIRED_OR_PREMATURE_SLOT")
    return {"wrong_126_and_old_post_refused": True, "false_or_nonzero_actual_parent_refused": True,
            "other_inode_and_out_of_order_close_refused": True, "early_slot_refused": True}


def joined(folder, fail=None):
    folder.mkdir()
    lock = folder / "private.lock"
    lock.touch()
    report = folder / "job"
    report.mkdir()
    marker = folder / "daily-plan.ready"
    core = A.engine({"previous_controller": C.read(META)["original_interface"]["engine_release"]})
    source = (
        "import json, os, subprocess, sys, time; from pathlib import Path\n"
        "role, fd, inode, marker, board, fail = sys.argv[1:]; marker=Path(marker); board=Path(board)\n"
        "assert os.fstat(int(fd)).st_ino==int(inode)\n"
        "assert role!='month' or marker.exists()\n"
        "assert role!='daily' or fail=='1' or not marker.exists()\n"
        "if role=='daily' and fail!='1': marker.write_text(str(os.getpid()))\n"
        "if role=='daily' and fail=='1': raise SystemExit(9)\n"
        "status=0\n"
        "for phase in ('compute','check'):\n"
        " code=9 if fail=='1' and phase=='check' else 0\n"
        " child=subprocess.Popen([sys.executable,'-I','-B','-c','import sys; sys.exit(int(sys.argv[1]))',str(code)])\n"
        " status=child.wait()\n"
        " (board/(role+'-'+phase+'.wait.json')).write_text(json.dumps({'pid':child.pid,'parent':os.getpid(),'exit':status}))\n"
        " if status: break\n"
        "time.sleep(.15); sys.exit(status)\n"
    )
    deadline = A.time.monotonic() + 12
    starts = []

    def child(role, fd):
        starts.append(role)
        return [sys.executable, "-I", "-B", "-c", source, role, str(fd), str(lock.stat().st_ino),
                str(marker), str(report), "1" if fail == role else "0"], deadline

    def begin_month(fd, lease, launch, plan):
        assert C.read_pin(lease)["fd"] == C.read_pin(launch)["inherited_fd"] == fd
        assert plan["parent_pid"] == C.read_pin(launch)["pid"]
        return child("month", fd)

    def collect(role, waiting, _plan):
        waits = {phase: C.read(report/f"{role}-{phase}.wait.json") for phase in ("compute","check")}
        assert len({running["pid"] for running in waits.values()}) == 2
        assert all(running["parent"] == waiting["pid"] and running["exit"] == 0 for running in waits.values())
        return waits

    with redirect_stdout(StringIO()):
        outcome = core.joined(report, lock, lambda pid: [pid,"private-fixture"], [], lambda fd, _: child("daily", fd),
                              lambda pid: {"parent_pid":pid,"task":C.DAY} if marker.is_file() else None,
                              begin_month, collect, deadline, synthetic=True)
    result = C.read(report / "RESULT.json")
    assert result["shared_fd_closed"] and result["formal_write"] is result["production"] is False
    assert result["waits"].keys() == set(starts)
    expected = {"daily": 9} if fail == "daily" else {"daily": 0, "month": 9 if fail else 0}
    assert {role: r["native_exit"] for role,r in result["waits"].items()} == expected
    assert (outcome == 0) == (fail is None)
    assert set(result["business"]) == (set() if fail=="daily" else {"daily"} if fail=="month" else {"daily","month"})
    blob = C.pin(report / "RESULT.json")
    return {"rc": outcome,"branch_exits":expected,"native_successful_A_B_exits":result["business"],"starts":starts,
            "private_fixture_result_sha256":blob["sha256"],"shared_fixture_descriptor_closed":True}


def parent_and_release(folder, exit_code):
    folder.mkdir()
    script = folder / "controller.py"
    script.write_text(f"import sys; assert sys.argv[1]=='parent'; print('private outer'); sys.exit({exit_code})\n")
    job = folder / "job"
    job.mkdir()
    args = SimpleNamespace(job="job", formal=str(script), formal_sha256="private", contract_sha256="private", wait_seconds=8)
    native_parent = C.rebind(A.dispatch, HERE=folder, CLAIM=folder/"absent-private-claim", PY=Path(sys.executable))
    with redirect_stdout(StringIO()):
        assert native_parent(args, job) == exit_code
    wait_ref = C.pin(job/"WAIT.json")
    wait = C.read_pin(wait_ref)
    assert wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == exit_code
    if exit_code:
        assert not (job/"SAME_INODE_RELEASE.json").exists()
        return {"actual_outer_exit":exit_code,"failed_wait_preserved":True}
    result = seal(job/"RESULT.json",{"private":True})
    lock = folder/"bounded.lock"
    lock.touch()
    stamp = lock.stat()
    lease = {"lock":str(lock),"device":stamp.st_dev,"inode":stamp.st_ino}
    with lock.open("rb") as other:
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        refused(lambda: R.release_once(job,wait_ref,result,lease,lock=lock,budget=0),
                "WAITING_FOR_WAVE32_EXCLUSIVE_SAME_INODE_RELEASE",G.Pending)
    same = R.release_once(job,wait_ref,result,lease,lock=lock,budget=1)
    assert same == R.release_once(job,wait_ref,result,lease,lock=lock,budget=1)
    return {"actual_outer_exit":0,"private_same_inode_reacquired_closed":True,"repeat_same_ref":True,"busy_refused":True}


if __name__ == "__main__":
    with TemporaryDirectory(prefix="private-day01-month31-", dir=HERE) as temp:
        root = Path(temp)
        sandbox(root)
        outcome = {"status":"PASS_EXACT_MANAGED_PAIR_PRIVATE_PROCESSES",
                   "fiscal_predecessor_rejections":predecessor_checks(root),
                   "contract":scope_contract(root/"contract"),
                   "pair_both":joined(root/"both"),"pair_daily_failure":joined(root/"day-fail","daily"),
                   "pair_month_failure":joined(root/"month-fail","month"),
                   "real_outer_parent":parent_and_release(root/"outer-pass",0),
                   "real_outer_parent_failure":parent_and_release(root/"outer-fail",13),
                   "production_started":False,"formal_written":False,"production_lock_opened":False}
    print(json.dumps(outcome,ensure_ascii=False,indent=2))

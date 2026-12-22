"""Exercise the actual gates and borrowed parent with temporary processes and files."""

import contextlib
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import controller
import contract as frozen_contract
from contract import HERE, MONTHLY, pin, read
from fiscal_gate import Pending, TECH_IDS, technical_waits
from prepare_pair import PREVIEW
from review import recover_candidates, replay


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False) + "\n", encoding="utf-8")
    return pin(path)


def refused(action, marker, kind=ValueError):
    try:
        action()
    except kind as error:
        assert marker in str(error), error
        return str(error)
    raise AssertionError(f"Missing rejection {marker}")


def fixture_technical(folder):
    after, tech = folder / "after", folder / "tech"
    attempt = tech / "attempts/current"
    t0, t1, t2, t3, t4 = [f"2026-12-09T01:00:0{i}+11:00" for i in range(5)]
    lock = {"path": str(folder / "synthetic.lock"), "device": 41, "inode": 42}
    fiscal = {"at": t0}
    after.mkdir(parents=True)
    failed_child = subprocess.run([sys.executable, "-I", "-B", "-c", "raise SystemExit(7)"], check=False)
    wait_row = {"source": "ACTUAL_PARENT_WAIT", "native_exit": failed_child.returncode, "pid": 221, "at": t2}
    write(after / "NATIVE_WAIT.json", wait_row)
    verify = lambda: technical_waits(lock, fiscal, after, tech)
    statuses = {"actual_technical_subprocess_failure": refused(verify, "TECHNICAL_ACTUAL_PARENT_FAILED_PRESERVE")}
    slot = {"private_test_only": True}
    launch = write(after / "NATIVE_LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": 221, "at": t1, "slot": slot})
    (after / "native.stderr").touch()
    outcomes, checks = [], []
    for native, pid in zip(TECH_IDS, (331, 332), strict=True):
        lane = attempt / str(native)
        owner = tech / f"2010_03_{native}"
        lane_wait = {"source": "ACTUAL_PARENT_WAIT", "pid": pid, "native_exit": 0, "at": t2}
        write(lane / "LAUNCH.json", {"pid": pid})
        b_exit = write(owner / "native" / f"{native}_isolated_check/check.exit.json",
                       {"source": "OWN_SUBPROCESS_WAIT", "native_exit": 0, "reason": None})
        bound = write(owner / "READBACK.json", {"record": {"native": native, "keys": 79632, "samples": 0},
                                              "structure_differences": 0, "numeric_differences": 0})
        result = write(lane / "LANE_RESULT.json", {"native": native, "pid": pid, "lease": lock, "formal_credit": 0,
                                                "readback": bound, "native_check_exit": b_exit})
        outcomes.append(lane_wait | {"native": native, "result": result})
        write(lane / "WAIT.json", lane_wait | {"native": native})
        summary = write(owner / "independent_arithmetic/SUMMARY.json", {"native": native, "readback": bound,
                        "status": "PASS_INDEPENDENT_SUPPLEMENT", "target_comparisons": 5292, "failures": [],
                        "formal_credit_delta": 0})
        checks.append({"native": native, "exit": 0, "original_wait": pin(lane / "WAIT.json"), "summary": summary,
                       "started_at": t2, "checked_at": t3})
    result = write(attempt / "NATIVE_RESULT.json", {"status": "PASS_TWO_ORIGINAL_NATIVE_LANES", "slot": slot,
                   "outcomes": outcomes, "own_descriptor_closed": True, "formal_credit": 0, "same_inode": lock})
    output = write(after / "native.stdout", result)
    wait = write(after / "NATIVE_WAIT.json", wait_row | {"native_exit": 0, "stdout": output,
                  "stderr": pin(after / "native.stderr"), "launch": launch})
    statuses["missing_supplement"] = refused(verify, "SUPPLEMENT_RESULT", Pending)
    release = write(after / "SAME_INODE_RELEASE.json", lock | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                    "native_parent_wait": wait, "native_result": result, "acquired": True, "closed": True,
                    "acquired_at": t3, "closed_at": t4})
    path = after / "SUPPLEMENT_RESULT.json"
    supplement = {"status": "PASS_BOTH_SUPPLEMENTS", "formal_credit_delta": 0, "native_wait": wait,
                  "native_result": result, "checks": checks, "same_inode_release": release, "at_finished": t4}
    write(path, supplement | {"checks": [checks[0] | {"native": 195587}, checks[1]]})
    statuses["stale_scope"] = refused(verify, "TECHNICAL_EXACT_BOTH_SUPPLEMENTS")
    write(path, supplement | {"checks": [checks[0] | {"exit": 6}, checks[1]]})
    statuses["subprocess_nonzero"] = refused(verify, "TECHNICAL_EXACT_SUPPLEMENT_RESULT")
    write(path, supplement)
    assert verify()["same_inode_release"] == release
    return statuses | {"both_original_waits_and_supplements": "PASS"}


def private_pair(folder, fail):
    folder.mkdir()
    lock = folder / "fixture.lock"
    lock.touch()
    job = folder / "job"
    job.mkdir()
    marker = folder / "daily-plan"
    program = (
        "import os,sys,time; from pathlib import Path; "
        "role, fd, inode, path, exit_code = sys.argv[1:]; "
        "assert os.fstat(int(fd)).st_ino == int(inode); "
        "marker = Path(path); "
        "marker.write_text('bound native daily plan') if role == 'daily' and exit_code == '0' else None; "
        "assert role != 'month' or marker.is_file(); "
        "time.sleep(0.22); print(role); raise SystemExit(int(exit_code))"
    )
    source = read(MONTHLY / "wave31/pair_controller_candidate/PAIR_INPUTS.json")["original_pair_release"]
    old = controller.engine({"previous_controller": source})
    ends = time.monotonic() + 8
    starts = []

    def command(role, fd):
        starts.append(role)
        return [sys.executable, "-I", "-B", "-c", program, role, str(fd), str(lock.stat().st_ino),
                str(marker), str(9 if fail == role else 0)], ends

    def probe(pid):
        return {"parent_pid": pid, "task": controller.DAY} if marker.is_file() else None

    def start_month(fd, acquisition, launch, plan):
        assert read(acquisition["path"])["fd"] == read(launch["path"])["inherited_fd"] == fd
        assert read(launch["path"])["pid"] == plan["parent_pid"]
        return command("month", fd)

    def collect(role, settled, plan):
        assert read(job / f"{role}.launch.json")["pid"] == settled["pid"]
        return {"fixture": role, "plan": plan}

    with contextlib.redirect_stdout(StringIO()):
        code = old.joined(job, lock, lambda pid: [pid, "private-test"], [],
                          lambda fd, _ref: command("daily", fd), probe, start_month, collect, ends, synthetic=True)
    result = read(job / "RESULT.json")
    assert result["formal_write"] is False and result["shared_fd_closed"] is True and result["production"] is False
    if fail == "daily":
        assert code == 1 and starts == ["daily"] and result["waits"]["daily"]["native_exit"] == 9
        assert result["problems"]["daily_preparation"] == "DAY_FINAL_PLAN_ABSENT_NO_MONTH_DISPATCH"
    elif fail == "month":
        assert code == 1 and starts == ["daily", "month"] and result["waits"]["month"]["native_exit"] == 9
        assert set(result["business"]) == {"daily"}
    else:
        assert code == 0 and starts == ["daily", "month"] and set(result["business"]) == {"daily", "month"}
    return {"exit": code, "starts": starts, "child_exits": {k: v["native_exit"] for k, v in result["waits"].items()}}


def private_recovery(folder):
    out, staged = folder / "accepted", folder / "rebuilt"
    day = {"product": write(staged / "DAILY_PHYSICAL.json", {"fixture": "day-physical"})}
    month = {"inventory": write(staged / "MONTH_PHYSICAL.json", {"fixture": "month-physical"})}
    out.mkdir()
    day_physical = out / "DAILY_PHYSICAL.json"
    day_physical.write_bytes(Path(day["product"]["path"]).read_bytes())
    retained = write(out / "DAILY_CANDIDATE.json", day | {"product": pin(day_physical)})
    candidates = recover_candidates(out, staged, day, month)
    assert candidates["daily"] == retained and recover_candidates(out, staged, day, month) == candidates
    day_physical.write_bytes(b"{}\n")
    result = refused(lambda: recover_candidates(out, staged, day, month), "PRESERVE_EXISTING_DIFFERENT")
    assert day_physical.read_bytes() == b"{}\n"
    job = folder / "controller_runs/failed-native"
    write(job / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": 1})
    with patch("review.HERE", folder):
        failed_review = refused(lambda: replay(job), "WAVE32_PARENT_FAILED_PRESERVE_WITHOUT_REVIEW")
    return {"partial_publication_reused": True, "repeat_idempotent": True, "drift": result,
            "failed_original_parent": failed_review}


def private_contract(folder):
    preview = read(PREVIEW)
    prior = read(MONTHLY / "wave31/pair_controller_candidate/PAIR_INPUTS.json")
    fiscal = folder / "fiscal"
    formal = write(fiscal / "FORMAL_ACCEPTANCE.json", {"private_test_only": True})
    attempt = fiscal / "attempt"
    attempt.mkdir()
    stub = write(folder / "private-gate-fixture.json", {"private_test_only": True})
    for name in frozen_contract.CODE:
        target = folder / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((HERE / name).read_bytes())
    write(folder / "PAIR_INPUTS.json", {
        "pair": frozen_contract.PAIR, "source_controller": frozen_contract.ISSUER,
        "daily": preview["daily"]["preview"], "monthly": preview["monthly"]["preview"],
        "queue_scan": preview["queue"], "original_pair_release": prior["original_pair_release"],
        "resources": prior["resources"], "custody": stub, "technical_launcher": pin(HERE / "fiscal_gate.py"),
        "fiscal": {"formal": formal, "shared_lock": {"path": str(frozen_contract.REAL_LOCK), "private_test_only": True},
                   "refs": {"staging": stub, "parent": stub, "admission": stub, "compute": stub}},
    })
    with patch.multiple(frozen_contract, HERE=folder, FHOME=attempt):
        case = frozen_contract.contract()
    c, digest, sources, _, _, _, node, queue = case
    assert c["pair"] == [preview[role]["scope"] for role in ("daily", "monthly")]
    assert (c["daily"]["keys"], c["daily"]["samples"]) == (65790, 72)
    assert (c["month"]["keys"], c["month"]["samples"]) == (27084, 1464)
    assert node["task"]["id"] == c["month"]["scope"] and queue["daily"]["first_unposted"] == c["daily"]["scope"]
    assert sources["fiscal_handoff"] == formal and len(digest) == 64
    controller.runtime(c["installed"])
    owner = folder / "candidate_month"
    staged = c | {"month": c["month"] | {"owner": str(owner), "output": str(owner / "runs" / c["month"]["scope"])}}
    with patch("controller.MONTH_OWNER", owner):
        result = controller.installed_month((staged, *case[1:]), create=True)
        assert controller.installed_month((staged, *case[1:])) == result
    isolated = read(result["month"]["node"]["path"])["task"]
    assert isolated["cwd"] == str(owner) and isolated["outputs"] == [str(owner / "runs" / c["month"]["scope"])]
    assert isolated["command"][3] == str(HERE / "month_adapter.py")
    return {"two_frozen_scopes": c["pair"], "month_runtime_cwd_bound": True, "actual_asset_paths_read_back": True}


def private_slot_window():
    moment = datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc)
    old = (moment - timedelta(seconds=10)).isoformat()
    newer = (moment - timedelta(seconds=1)).isoformat()
    window_end = (moment + timedelta(minutes=2)).isoformat()
    identity = (601, "isolated-example")
    expected = {"controller_pid": 601, "controller_identity": list(identity),
                "technical_handoff": {"fixture": "only"}}
    prior = {"closed_at": old, "posted_at": old, "technical_closed_at": newer}
    slot = expected | {"start_at": newer, "end_at": window_end}
    assert controller.verify_slot(slot, expected, 601, identity, prior, moment) > time.monotonic()
    early = refused(lambda: controller.verify_slot(slot | {"start_at": old}, expected, 601, identity, prior, moment),
                    "PAIR_EXPIRED_OR_PREMATURE_SLOT")
    stale = refused(lambda: controller.verify_slot(slot | {"technical_handoff": {}}, expected, 601, identity,
                                                   prior, moment), "EXACT_SIGNED_PAIR_BINDING")
    return {"private_window_matches": True, "premature": early, "old_custody": stale}


if __name__ == "__main__":
    with TemporaryDirectory(prefix="wave32-private-", dir=HERE) as directory:
        base = Path(directory)
        verified = {"status": "PASS_ISOLATED_WAVE32", "technical": fixture_technical(base / "technical"),
                    "daily_preparation_failure": private_pair(base / "daily-failure", "daily"),
                    "monthly_failure_after_daily_plan": private_pair(base / "monthly-failure", "month"),
                    "paired_parent_inherits_one_private_fd": private_pair(base / "paired-success", None),
                    "physical_recovery": private_recovery(base / "physical"),
                    "original_pair_contract": private_contract(base / "pair-scope"),
                    "private_slot_window": private_slot_window(), "opened_production_lock": False,
                    "signed_production_slot": False, "started_production": False, "wrote_formal_book": False}
    print(json.dumps(verified, ensure_ascii=False, indent=2))

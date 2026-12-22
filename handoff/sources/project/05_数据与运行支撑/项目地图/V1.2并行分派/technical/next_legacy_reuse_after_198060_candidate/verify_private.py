"""Exercise the unedited original resource supervisor with short private subprocesses."""
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from future import (HERE, LANES, OWNERS, bind_original_b, check_state, now, original_phase, plan_for,
                    supervise_lane, validate_wait, worker)
from preflight import need, read


def refused(call, token):
    try:
        call()
    except (ValueError, FileNotFoundError) as error:
        need(token in str(error), f"WRONG_REJECTION:{error}")
        return str(error)
    raise AssertionError(token)


def fake_lane(home, year, private_lease):
    lease_fd = int(os.environ["PRIVATE_TEST_FD"])
    _, plan = plan_for(year)
    phase = original_phase(home, now() + timedelta(seconds=10), lock_path=private_lease)
    result = {"scope": plan["scope"], "supervisor_pid": os.getpid()}
    with os.fdopen(lease_fd, "rb") as passed:
        try:
            phase(passed, "compute", "A-001")
            result["a"] = validate_wait(home, "compute", "A-001", plan, expected_parent=os.getpid())
            phase(passed, "check", "B-001")
            result["b"] = validate_wait(home, "check", "B-001", plan, expected_parent=os.getpid())
        except ValueError as error:
            result["failure"] = str(error)
    (home / "LANE.json").write_text(json.dumps(result))
    return 1 if "failure" in result else 0


def test():
    retained = {}
    for year, (native, _, _, _, _) in LANES.items():
        ref, plan = plan_for(year)
        check_state(plan, complete=False)
        checker = bind_original_b(OWNERS / year / "adapter.py")
        retained[year] = {
            "plan": ref, "old_keys": plan["old_keys"], "remaining_keys": plan["missing_keys"],
            "b_source": checker.__code__.co_filename,
            "b_refuses_partial": refused(lambda: check_state(plan, complete=True), "EXACT_PHASE_BOUNDARY"),
        }
    unauthorized = refused(lambda: worker(HERE / "unissued", "2012", "compute", "A-001"),
                           "EXACT_ORIGINAL_CONTROLLER_CHAT_REQUIRED")
    unauthorized_supervisor = refused(lambda: supervise_lane(HERE / "unissued", "2012", None, now(), now()),
                                      "EXACT_ORIGINAL_CONTROLLER_CHAT_REQUIRED")
    stub = """
import json, os, sys, time
from pathlib import Path
scope, abort = __VALUES__
role, task = sys.argv[1:]
fd = os.fstat(int(os.environ['V12_PRICE265_SHARED_LOCK_FD']))
time.sleep(.25)
if abort and role == 'compute':
    sys.exit(17)
Path(task + '.json').write_text(json.dumps(dict(scope=scope, role=role, task=task, pid=os.getpid(),
              parent=os.getppid(), lease=[fd.st_dev, fd.st_ino], tmp=os.environ['TMPDIR'])))
"""
    with TemporaryDirectory(prefix="year-lane-fixture-", dir=HERE) as temp:
        private = Path(temp)
        lease_path = private / "lease"
        specs = [(year, private / year) for year in LANES]
        for year, home in specs:
            home.mkdir()
            (home / "tmp").mkdir()
            plan = plan_for(year)[1]
            (home / "recover.py").write_text(stub.replace("__VALUES__", repr((plan["scope"], year == "2013"))))
        with lease_path.open("xb+") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fd = lease.fileno()
            st = os.fstat(fd)
            children = [
                subprocess.Popen([sys.executable, "-B", __file__, "lane", str(home), year, str(lease_path)],
                                 pass_fds=(fd,), env=os.environ | {"PRIVATE_TEST_FD": str(fd)})
                for year, home in specs
            ]
            need([child.wait(timeout=25) for child in children] == [0, 1], "ACTUAL_PRIVATE_LANE_EXIT_CODE")
        with lease_path.open("rb") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        good, bad = (read(home / "LANE.json") for _, home in specs)
        a = read(specs[0][1] / "A-001.json")
        b = read(specs[0][1] / "B-001.json")
        failure = read(specs[1][1] / "native/A-001/compute.exit.json")
        need(good["supervisor_pid"] != bad["supervisor_pid"] and a["pid"] != b["pid"]
             and a["lease"] == b["lease"] == [st.st_dev, st.st_ino]
             and not (specs[1][1] / "native/B-001").exists()
             and failure["native_exit"] == 17 and failure["source"] == "OWN_SUBPROCESS_WAIT"
             and a["tmp"] == b["tmp"] == str(specs[0][1] / "tmp"), "PRIVATE_INHERITANCE_OR_FAILURE_ISOLATION")
        forged = refused(lambda: validate_wait(specs[0][1], "compute", "A-001", plan_for("2013")[1],
                                              expected_parent=good["supervisor_pid"]), "ACTUAL_MATCHING_NATIVE_WAIT_REQUIRED")
        failed_as_success = refused(lambda: validate_wait(specs[1][1], "compute", "A-001", plan_for("2013")[1],
                                                        expected_parent=bad["supervisor_pid"]), "A-001.json")
        good_waits = [read(specs[0][1] / f"native/{task}/{role}.exit.json")
                      for task, role in (("A-001", "compute"), ("B-001", "check"))]
        return {"status": "PRIVATE_ORIGINAL_SUPERVISOR_PASS", "retained": retained, "unauthorized": unauthorized,
                "unauthorized_supervisor": unauthorized_supervisor,
                "same_private_inode": [st.st_dev, st.st_ino], "private_lease_reacquired": True,
                "fixture_supervisor_pids": [child.pid for child in children],
                "fixture_success_native_waits": good_waits, "fixture_other_lane_actual_wait": failure,
                "fixture_wrong_scope_rejected": forged, "fixture_failed_a_rejected": failed_as_success,
                "fixture_failed_lane_b_launched": False, "production_lock_opened": False,
                "production_started": False, "formal_credit": 0}


if __name__ == "__main__":
    if len(sys.argv) > 1:
        if len(sys.argv) != 5 or sys.argv[1] != "lane":
            raise SystemExit(2)
        raise SystemExit(fake_lane(Path(sys.argv[2]), sys.argv[3], Path(sys.argv[4])))
    print(json.dumps(test(), ensure_ascii=False, indent=2))

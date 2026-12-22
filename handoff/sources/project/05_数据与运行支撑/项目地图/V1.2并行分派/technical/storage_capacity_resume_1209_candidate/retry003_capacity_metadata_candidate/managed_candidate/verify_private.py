"""Exercise the rebound original dispatcher and children with a private inode and stubbed data."""
from datetime import datetime, timedelta, timezone
import fcntl
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
SELF = Path(__file__).resolve()
spec = spec_from_file_location("_governed_c140_candidate", HERE / "managed.py")
managed = module_from_spec(spec)
spec.loader.exec_module(managed)
KEY = "TECH265_PRIVATE_GOVERNED_TEST_ROOT"
A_FAIL = "TECH265_PRIVATE_FAIL_SECOND_A"


def fixture(root):
    root = root.resolve(strict=True)
    managed.need(root.parent == HERE and root.name.startswith("private-managed-"), "PRIVATE_TEST_DIRECTORY_REQUIRED")
    entry, prior = managed.original()
    entry.LOCK = root / "private.lock"
    entry.C.LOCK = entry.LOCK
    entry.ATTEMPT = root
    entry.BOARD, entry.OWNER = root / "board", root / "owner"
    entry.AUTH, entry.SLOT = root / "PRIVATE_SOURCE_PLACEHOLDER.json", root / "PRIVATE_SLOT.json"
    entry.coordinator = lambda: managed.need(os.environ.get(KEY) == str(root), "PRIVATE_FIXTURE_ONLY")
    entry.grant = lambda _settings, *, live: entry.pin(entry.AUTH)
    settings = {"inherited_oracle": {"fixture": True}, "d74": [], "calendar": {"path": str(root / "calendar-fake")}}
    entry.C.expectation = lambda: settings
    entry.C.bind_owner = lambda path, *_: path.mkdir()
    bind = {"private_driver": managed.pin(SELF), "private_data_adapter": True}
    lock = entry.LOCK.stat()
    inode = {"path": str(entry.LOCK), "device": lock.st_dev, "inode": lock.st_ino}

    def verified():
        state = entry.read(root / "PRIVATE_PREDECESSOR.json")
        if state["decision"] != "PRIVATE_TEST_SELECTED_FIXTURE":
            raise entry.C.Pending("PRIVATE_CURRENT_PREDECESSOR_REFUSED")
        with (root / "LIVE_PREDECESSOR_CALLS.txt").open("a") as out:
            out.write(f"{os.getpid()} {sys.argv[1] if len(sys.argv)>1 else 'harness'}\n")
        return {"same_inode": inode, "minimum_start": state["not_before"], "governed_wiring": bind,
                "idle_window": {k: state[k] for k in ("not_before", "launch_by")}}

    def source_product_stub(_owner):
        def compute(native):
            managed.need(native == entry.C.NATIVE, "PRIVATE_COMPUTE_NATIVE_CHANGED")
            segment = int(sys.argv[-1][-3:])
            if os.environ.get(A_FAIL) == "1" and segment == 2:
                raise SystemExit(3)
            return {"published": 3 if segment == 6 else 12, "keys": min(segment * 12, 63) * 1264,
                    "complete": segment == 6, "opens": [], "synthetic_data": True}

        def check(native, *, allow_empty):
            managed.need(native == entry.C.NATIVE and allow_empty is False, "PRIVATE_CHECK_SCOPE_CHANGED")
            entry.C.save(entry.OWNER / f"CHECK_{native}.json", {"synthetic": True})
            return {"synthetic_data": True}

        return SimpleNamespace(compute=compute, check=check)

    entry.C.original_adapter = source_product_stub
    entry.checked_b = lambda path: entry.read(path / f"CHECK_{entry.C.NATIVE}.json")
    managed.bind(entry, prior, SELF, verified, bind)
    return entry, settings


def prepared(root, *, outside_window=False):
    root = Path(root)
    (root / "private.lock").touch(exist_ok=False)
    now = datetime.now(timezone.utc)
    entry, settings = fixture(root)
    entry.C.save(entry.AUTH, {"fixture": "NO_USER_AUTHORITY_OR_PRODUCTION_SOURCE", "issued_at": (now - timedelta(minutes=10)).isoformat(),
                              "expires_at": (now + timedelta(minutes=15)).isoformat()})
    entry.C.save(root / "PRIVATE_PREDECESSOR.json", {"decision": "PRIVATE_TEST_SELECTED_FIXTURE",
                 "not_before": (now - timedelta(minutes=5)).isoformat(), "launch_by": (now + timedelta(minutes=5)).isoformat()})
    fields = entry.fields(settings, live=True)
    end_delta = timedelta(minutes=6 if outside_window else 4)
    slot = entry.C.save(entry.SLOT, fields | {"start_at": (now - timedelta(minutes=2)).isoformat(),
                                            "end_at": (now + end_delta).isoformat()})
    return entry, slot


def run_case(fail, *, wrong_fd=False, outside_window=False, stale_gate=False, busy_inode=False):
    root = Path(mkdtemp(prefix="private-managed-", dir=HERE))
    os.environ[KEY] = str(root)
    os.environ[A_FAIL] = "1" if fail else "0"
    entry, slot = prepared(root, outside_window=outside_window)
    if stale_gate:
        path = root / "PRIVATE_PREDECESSOR.json"
        path.write_text(json.dumps(entry.read(path) | {"decision": "PRIVATE_PRIOR_WITHDRAWN"}))
    lock_path = entry.LOCK
    if wrong_fd:
        lock_path = root / "other-private.lock"
        lock_path.touch(exist_ok=False)
    fd = os.open(lock_path, os.O_RDWR)
    occupied_fd = os.open(lock_path, os.O_RDWR) if busy_inode else None
    try:
        fcntl.flock(occupied_fd if busy_inode else fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            answer, exit_code = entry.attach(slot["sha256"], fd)
        except BlockingIOError:
            managed.need(busy_inode and not entry.BOARD.exists(), "BUSY_PRIVATE_INODE_MUST_NEVER_START_CHILD")
            return {"refusal": "ORIGINAL_FLOCK_BUSY_PRIVATE_INODE", "private_owner_created": entry.OWNER.exists()}
        except (entry.C.Pending, ValueError) as issue:
            expected = ("INHERITED_COORDINATOR_INODE_REQUIRED" if wrong_fd else
                        "ORIGINAL_SLOT_MUST_BIND_THIS_LAUNCHER_AND_COORDINATOR_WINDOW" if outside_window
                        else "PRIVATE_CURRENT_PREDECESSOR_REFUSED")
            managed.need((wrong_fd or outside_window or stale_gate) and str(issue) == expected and not entry.BOARD.exists(),
                         "PRIVATE_ATTACH_SHOULD_FAIL_BEFORE_LAUNCH:" + str(issue))
            return {"refusal": str(issue), "private_owner_created": entry.OWNER.exists()}
    finally:
        if occupied_fd is not None:
            os.close(occupied_fd)
        os.close(fd)
    expected = 2 if fail else 0
    managed.need(exit_code == expected and answer["native_exit"] == expected, "PRIVATE_NATIVE_PARENT_UNEXPECTED_EXIT")
    launch = entry.read(entry.BOARD / "LAUNCH.json")
    original_wait = entry.read(entry.BOARD / "WAIT.json")
    managed.need(launch["argv"] == entry.command("native-parent", slot["sha256"], fd)
                 and original_wait["pid"] == launch["pid"] and original_wait["native_exit"] == expected,
                 "ACTUAL_PARENT_ARGV_OR_WAIT_CHANGED")
    calls = (root / "LIVE_PREDECESSOR_CALLS.txt").read_text().splitlines()
    managed.need(f"{launch['pid']} native-parent" in calls and sum(row.endswith(" harness") for row in calls) == 2,
                 "ATTACH_AND_NATIVE_PARENT_DID_NOT_INDEPENDENTLY_RUN_LIVE_PREDECESSOR")
    phases = []
    for phase in sorted((entry.OWNER / "native").glob("*/*.launch.json")):
        row = entry.read(phase)
        phases.append({"task": phase.parent.name, "role": phase.name.split(".")[0],
                       "argv": row["argv"], "pid": row["pid"]})
        managed.need(row["argv"][:6] == entry.command("phase") and row["argv"][6] == slot["sha256"]
                     and int(row["argv"][7]) == fd, "ACTUAL_CHILD_ISOLATED_ARGV_OR_PRIVATE_DESCRIPTOR_CHANGED")
    result, closed = entry.close(slot["sha256"])
    managed.need(closed == expected and result["formal_credit"] == 0, "ORIGINAL_PRIVATE_CLOSE_FAILED")
    if fail:
        failed_a = entry.read(entry.OWNER / "native" / "123136_segment002" / "compute.exit.json")
        managed.need(len(phases) == 2 and failed_a["native_exit"] == 3 and not
                     (entry.OWNER / "native" / "123136").exists(), "PRIVATE_FAILED_A_STARTED_B")
    else:
        managed.need(len(phases) == 7 and {r["task"] for r in phases} ==
                     {f"123136_segment{i:03d}" for i in range(1, 7)} | {"123136"},
                     "PRIVATE_SIX_A_THEN_ONE_B_REQUIRED")
        product = entry.last_json(entry.BOARD / "native.stdout")
        managed.need([item["role"] for item in product["phases"]] == ["compute"] * 6 + ["check"]
                     and all(not item["d74_open_paths"] for item in product["phases"]), "PRIVATE_ACTUAL_ROLE_SEQUENCE")
    return {"private_root": str(root), "parent_pid": launch["pid"], "parent_exit": exit_code,
            "predecessor_calls": calls, "child_phases": phases, "private_close": result}


def check_idle():
    now = datetime.now(timezone.utc)
    entry, _ = managed.original()
    prefix = (now - timedelta(minutes=5)).isoformat()
    fiscal = {"formal": {"private": "fiscal"}, "books": {"private": "books"}}
    cross = {"independent_readback": {"private": "review"}, "release": {"private": "cross"}}
    row = {"issuer_chat": entry.C.ISSUER, "scope": managed.WORK["scope"], "case": "EXCLUSIVE_TECH_123136_2014_IDLE_WINDOW",
           "fiscal138": fiscal["formal"], "cross080": cross["independent_readback"],
           "latest_release": cross["release"], "formal_books": fiscal["books"],
           "day_month_priority": [managed.WORK["day"], managed.WORK["month"]],
           "day_month_disposition": "NO_PRIORITY_DAY_MONTH_SLOT_DUE_BEFORE_TECH_A_B_RELEASE",
           "reserve_until_original_release": True, "observed_at": now.isoformat(),
           "not_before": now.isoformat(), "launch_by": (now + timedelta(minutes=5)).isoformat()}
    managed.check_idle(entry, row, fiscal, cross, prefix)
    refused = []
    for name, change in (("day_month_slot_due", {"day_month_disposition": "RUN_DAY_MONTH_FIRST"}),
                         ("different_cross_release", {"latest_release": {"private": "wrong"}}),
                         ("leave_before_A_B_release", {"reserve_until_original_release": False})):
        try:
            managed.check_idle(entry, row | change, fiscal, cross, prefix)
        except ValueError as error:
            managed.need(str(error) == "IDLE_WINDOW_CUSTODY_OR_QUEUE_PRIORITY_CHANGED", "WRONG_IDLE_GUARD")
            refused.append(name)
        else:
            raise ValueError("PRIVATE_IDLE_GUARD_ADMITTED:" + name)
    return refused


def check_missing_cross():
    entry, _ = managed.original()
    root = Path(mkdtemp(prefix="private-managed-cross-", dir=HERE))
    managed.CROSS_PATHS = {key: root / value.name for key, value in managed.CROSS_PATHS.items()}
    managed.INDEPENDENT = root / managed.INDEPENDENT.name
    cases = []
    try:
        managed.actual_cross(entry, {})
    except entry.C.Pending as issue:
        managed.need(str(issue) == "WAIT_ACTUAL_CROSS080_088_PARENT_A_B_AND_SAME_INODE_RELEASE", "WRONG_CROSS_WAIT")
        cases.append(str(issue))
    else:
        raise ValueError("PRIVATE_MISSING_CROSS_TERMINAL_ADMITTED")
    entry.C.save(managed.CROSS_PATHS["parent_wait"], {"source": "ACTUAL_PARENT_WAIT", "scope": "cross26.00.2017",
                                                     "segment": "080_088", "native_exit": 1})
    try:
        managed.actual_cross(entry, {})
    except ValueError as issue:
        managed.need(str(issue) == "ACTUAL_CROSS080_PARENT_NONZERO_OR_WRONG_PRESERVE", "WRONG_CROSS_FAILURE_BOUNDARY")
        cases.append(str(issue))
    else:
        raise ValueError("PRIVATE_KNOWN_CROSS_PARENT_FAILURE_ADMITTED")
    return cases


if __name__ == "__main__":
    managed.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_PRIVATE_RUNTIME_REQUIRED")
    if len(sys.argv) > 1:
        native, _ = fixture(Path(os.environ[KEY]))
        try:
            answer, code = native.main()
        except (OSError, ValueError, KeyError, AssertionError, TypeError, subprocess.SubprocessError) as error:
            answer, code = {"private_refusal": str(error)}, 2
    else:
        answer = {"status": "ACTUAL_ORIGINAL_ATTACH_PARENT_AND_CHILDREN_TESTED_PRIVATELY",
                  "wrong_private_descriptor": run_case(False, wrong_fd=True),
                  "busy_private_descriptor": run_case(False, busy_inode=True),
                  "slot_exceeds_reserved_time": run_case(False, outside_window=True),
                  "withdrawn_predecessor": run_case(False, stale_gate=True),
                  "success": run_case(False), "A2_failure_suppresses_B": run_case(True),
                  "coordinator_idle_tests_refused": check_idle(), "missing_and_failed_cross_tests": check_missing_cross(),
                  "production_lock_opened": False,
                  "production_data_read": False, "formal_credit": 0}
        code = 0
    print(json.dumps(answer, ensure_ascii=False, indent=None if len(sys.argv)>1 else 2), flush=True)
    raise SystemExit(code)

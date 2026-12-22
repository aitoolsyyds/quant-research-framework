"""Manual, entirely private custody fixtures for the exact 195372 release selector."""
from datetime import datetime, timedelta, timezone
import fcntl
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("_test_original_195372_controller", HERE / "controller.py")
ctrl = module_from_spec(spec)
spec.loader.exec_module(ctrl)
P = ctrl.P
DIR = Path(mkdtemp(prefix="private-fixture-", dir=HERE))
BASE = datetime(2026, 12, 8, 22, 0, tzinfo=timezone.utc)
checks = {}
children = []


def save(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(body))
    return P.pin(path)


def at(minutes):
    return (BASE + timedelta(minutes=minutes)).isoformat()


def exact_wait(code):
    with subprocess.Popen([sys.executable, "-I", "-B", "-c", f"raise SystemExit({code})"], cwd=DIR) as p:
        actual = p.wait(timeout=5)
        assert actual == code
        children.append({"pid": p.pid, "actual_exit": actual})
        return {"source": "ACTUAL_PARENT_WAIT", "pid": p.pid, "native_exit": actual, "at": at(8)}


def refuses(name, reason, fn):
    try:
        fn()
    except ValueError as exc:
        assert str(exc).startswith(reason), (name, reason, str(exc))
        checks[name] = str(exc)
    else:
        raise AssertionError(f"unexpected acceptance {name}")


assert ctrl.HERE == HERE.parent and ctrl.ATTEMPT == HERE.parent / "attempt-001"
assert Path(ctrl.F.__file__) == HERE.parent / "future.py"
assert ctrl.ENTRY == HERE / "controller.py"
checks["original_unmodified_native_entry_and_attempt_retained"] = True
private_lease = DIR / "fixture.lock"
private_lease.touch(exist_ok=False)
got = private_lease.stat()
lock = {"path": str(private_lease), "device": got.st_dev, "inode": got.st_ino}

fiscal = {"formal": save(DIR / "fiscal_receipt.json", {"scope": "fixture-fiscal"}), "formal_at": at(1)}
release = save(DIR / "cross_closed.json", {"closed_at": at(3)})
cross_terminal = save(DIR / "cross_terminal.json", {"receipt": release})
part_dir = DIR / "cross-physical"
part = part_dir / "validation_output/PARTIAL_CHECK.json"
selected = ["2017-01-26", "2017-01-27", "2017-01-30", "2017-01-31", "2017-02-01", "2017-02-02",
            "2017-02-03", "2017-02-06", "2017-02-07", "2017-02-08", "2017-02-09", "2017-02-10",
            "2017-02-13", "2017-02-14", "2017-02-15", "2017-02-16"]
partial = {"status": "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE", "complete": False,
           "independent_samples": 15, "states": {"HELD": 16224}, "full_keys": 16224,
           "selected_days": selected, "differences": 0}
fake_cross = {"closed_at": at(3), "release": release, "terminal": cross_terminal,
              "phases": {"original_partial_check": save(part, partial)}}
transition = DIR / "transition"
cross_board = DIR / "cross-native"
started = save(transition / "START.json", {"scope": "fixture"})
with patch.multiple(P, TRANSITION=transition, CROSS_PHYSICAL=part_dir, CROSS_BOARD=cross_board,
                    CROSS_SLOT=DIR / "absent-cross-slot"):
    refuses("reservation_wait_before_cross_attempt", "WAIT_ORIGINAL_CROSS016_024_ATTEMPT", 
            lambda: P.cross_after_wave27(lock, fiscal, started))
    cross_board.mkdir()
    # This is the real sealed Cross verifier, running against the private absent WAIT.
    real_cross = P.verify_cross
    with patch.dict(real_cross.__globals__, {"CROSS_BOARD": cross_board}):
        refuses("actual_cross_wait_absent", "WAIT_ACTUAL_CROSS2017_016_024_PARENT",
                lambda: P.cross_after_wave27(lock, fiscal, started))
        save(cross_board / "WAIT.json", exact_wait(23))
        refuses("actual_cross_failed_parent_preserved", "WAIT_CROSS2017_FAILED_ATTEMPT_RESOLUTION:23",
                lambda: P.cross_after_wave27(lock, fiscal, started))
        save(cross_board / "WAIT.json", exact_wait(0))
        refuses("actual_cross_success_without_release", "WAIT_ACTUAL_CROSS2017_016_024_SAME_INODE_RELEASE",
                lambda: P.cross_after_wave27(lock, fiscal, started))
    with patch.object(P, "verify_cross", return_value=fake_cross):
        refuses("cross_transition_final_still_required", "WAIT_ORIGINAL_FISCAL_TO_CROSS_ACTUAL_TERMINAL",
                lambda: P.cross_after_wave27(lock, fiscal, started))
        save(transition / "RESULT.json", {"status": "FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK",
             "fiscal_formal": fiscal["formal"], "cross_terminal": cross_terminal, "cross_formal_bucket_credit": 0, "at": at(4)})
        cross = P.cross_after_wave27(lock, fiscal, started)
        assert cross == P.cross_after_wave27(lock, fiscal, started) and cross["release"] == release
        checks["exact_cross_custody_reloads_same_binding"] = True
        save(part, partial | {"independent_samples": 14})
        refuses("cross_partial_tampered", "EXACT_PREDECESSOR_PIN_CHANGED", lambda: P.cross_after_wave27(lock, fiscal, started))

runs = DIR / "day-runs"
job = runs / "private-day-job"
claim = DIR / "day-issued.json"
with patch.multiple(P, DAY_RUNS=runs, DAY_CLAIM=claim):
    assert P.day_after_wave27(lock, fiscal, cross) is None
    save(claim, {"test_only": True})
    refuses("day_claim_without_attempt", "DAY02_MONTH33_ORIGINAL_CLAIM_WITHOUT_ATTEMPT",
            lambda: P.day_after_wave27(lock, fiscal, cross))
    job.mkdir(parents=True)
    with subprocess.Popen([sys.executable, "-I", "-B", "-c", "import time; time.sleep(0.4)"], cwd=DIR) as live:
        assert live.poll() is None
        refuses("actual_live_day_no_parent_wait", "WAIT_ACTUAL_DAY02_MONTH33_NATIVE_PARENT_CURRENT_ATTEMPT",
                lambda: P.day_after_wave27(lock, fiscal, cross))
        assert live.wait(timeout=5) == 0
        children.append({"pid": live.pid, "actual_exit": live.returncode})
    save(job / "WAIT.json", exact_wait(17))
    refuses("day_actual_nonzero_parent_preserved", "WAIT_DAY02_MONTH33_FAILED_ATTEMPT_AND_RELEASE_RESOLUTION:17",
            lambda: P.day_after_wave27(lock, fiscal, cross))
    wait = save(job / "WAIT.json", exact_wait(0))
    refuses("day_ended_without_latest_release", "DAY02_MONTH33_ENDED_NEEDS_ORIGINAL_UPDATED_RELEASE_OR_TERMINAL",
            lambda: P.day_after_wave27(lock, fiscal, cross))
    day_result = save(job / "RESULT.json", {"test": "day"})
    with private_lease.open("rb") as fd:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        observed = {"path": str(private_lease), "device": got.st_dev, "inode": got.st_ino}
    phases = {"daily": {"scope": P.DAY_SCOPE[0]}, "month": {"scope": P.DAY_SCOPE[1]}}
    release_body = observed | {"parent_actual_wait": wait, "pair_result": day_result, "acquired": True, "closed": True,
                               "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired_at": at(9), "closed_at": at(10)}
    day_release = save(job / "SAME_INODE_RELEASE.json", release_body)
    terminal = {"status": "ACTUAL_PAIR_DAY02_MONTH33_RELEASED", "pair": P.DAY_SCOPE,
                "actual_parent_wait": wait, "original_result": day_result, "original_A_B_phases": phases,
                "same_inode_release": day_release}
    save(job / "NATIVE_TERMINAL_READBACK.json", terminal)
    slot = {"shared_lock": lock, "pair": P.DAY_SCOPE, "fiscal_formal": fiscal["formal"], "start_at": at(5),
            "wave27_handoff": {"cross_if_preceded": {"terminal": cross["terminal"], "release": cross["release"]}}}
    save(job / "JOINT_SLOT.json", slot)
    actual = {"status": "READ_BACK_ORIGINAL_DAY02_MONTH33_PARENT_AND_AB", "parent": wait, "result": day_result, "inode": lock,
              "original_AB": phases, "production_lock_opened": False}
    stdout = subprocess.CompletedProcess([], 0, json.dumps(actual), "")
    with patch.object(P.subprocess, "run", return_value=stdout):
        day = P.day_after_wave27(lock, fiscal, cross)
        assert day == P.day_after_wave27(lock, fiscal, cross) and day["release"] == day_release
        assert P.timestamp(day["closed_at"]) > P.timestamp(cross["closed_at"])
        checks["day_takes_newer_private_inode_release_and_is_read_idempotent"] = True
        save(job / "NATIVE_TERMINAL_READBACK.json", terminal | {"same_inode_release": cross["release"]})
        refuses("day_old_release_rejected", "DAY02_MONTH33_EXACT_ORIGINAL_RELEASE_AND_WAVE27_REQUIRED",
                lambda: P.day_after_wave27(lock, fiscal, cross))
        save(job / "NATIVE_TERMINAL_READBACK.json", terminal)
        save(job / "JOINT_SLOT.json", slot | {"wave27_handoff": {"cross_if_preceded": None}})
        refuses("day_without_exact_cross_predecessor", "DAY02_MONTH33_WRONG_CROSS016_024_PREDECESSOR",
                lambda: P.day_after_wave27(lock, fiscal, cross))
    (runs / "second-attempt").mkdir()
    refuses("ambiguous_second_attempt", "DAY02_MONTH33_MULTIPLE_ATTEMPTS", P.one_day_attempt)

saved = {"status": "PASS_PRIVATE_195372_CUSTODY_GATE", "private": str(DIR), "true_fixture_children": children,
         "checks": checks, "cross_success_test": "exact readback fixtures past real sealed verifier failure and waits",
         "day_success_test": "private inherited inode; sealed day release.actual outputs represented by contract fixture",
         "actual_production_lock_opened": False, "actual_production_dispatched": False, "formal_credit": 0}
out = save(DIR / "PRIVATE_RESULT.json", saved)
print(json.dumps(saved | {"receipt": out}, ensure_ascii=False, indent=2))

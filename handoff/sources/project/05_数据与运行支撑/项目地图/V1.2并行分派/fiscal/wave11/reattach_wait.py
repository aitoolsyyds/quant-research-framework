"""Reattach only to the live, recorded Cross26 resume helper for the same reservation."""
from pathlib import Path
import subprocess
import sys

import queue_wait
import run_pair as pair

A = pair.A


def main(sha):
    old = A.read(pair.HOME / "INITIAL_WAITER_IDENTITIES.json")
    own_pid = old["financial_waiter"]["pid"]
    gone = old["cross_old_waiter"]["pid"]
    prior_fiscal_exit = pair.HOME / "queue_wait.exit"
    assert int(prior_fiscal_exit.read_text()) == 75
    assert "CROSS26_RESERVATION_HAS_NO_PASS" in (pair.HOME / "queue_wait.log").read_text()
    assert A.process_identity(own_pid) is None and A.process_identity(gone) is None
    assert not pair.RUN.exists() and not (pair.HOME / "VERIFICATION.json").exists()
    assert old["fiscal_staging"] == A.pin(pair.STAGING) and old["fiscal_staging"]["sha256"] == sha
    A.checked(old["cross_runner"])
    plan = A.read(A.checked(old["cross_frozen_preflight"]))
    assert plan["task"] == pair.CROSS_SCOPE and plan["frozen_expected_keys"] == 15808

    started_path = pair.CROSS / "WAIT002_STARTED.json"
    started_ref = A.pin(started_path)
    started = A.read(A.checked(started_ref))
    assert started["same_cross26_task"] == pair.CROSS_SCOPE
    assert started["disposition"] == "WAIT_ONLY_RESUBMISSION_SAME_FROZEN_SCOPE"
    assert started["runner"] == old["cross_runner"]
    assert started["producer_preflight"] == old["cross_frozen_preflight"]
    prior_ref = started["prior_native_waiter"]
    assert Path(prior_ref["path"]) == pair.CROSS / "WAIT001_TERMINAL.json"
    prior = A.read(A.checked(prior_ref))
    assert prior["task"] == pair.CROSS_SCOPE and prior["first_wait_pid"] == gone
    assert prior["first_actual_wait_exit"] == 75 and prior["exact_first_pid_gone"] is True
    assert prior["first_lock_attempts"] == prior["first_cross26_native_launches"] == prior["first_factor_output_members"] == 0
    first = A.read(A.checked(prior["first_observed"]))
    assert first["pid"] == gone and first["identity"] == old["cross_old_waiter"]["identity"]
    assert first["waiter_script"] == old["cross_runner"]
    blocker = pair.CROSS / "QUEUE_BLOCKER.json"
    assert prior["first_timeout"] == A.pin(blocker)
    assert A.read(blocker)["ready_to_try_existing_lease"] is False

    lock = A.HEAVY.stat()
    assert (started["same_lock_device"], started["same_lock_inode"]) == (lock.st_dev, lock.st_ino)
    helper = A.checked(started["helper"])
    assert helper == pair.CROSS / "resume_wait.py"
    new_pid = started["new_waiter_pid"]
    assert type(new_pid) is int and new_pid not in (own_pid, gone)
    native_identity = A.process_identity(new_pid)
    assert native_identity and list(native_identity) == started["new_waiter_identity"]
    argv = started["actual_helper_argv"]
    expected_tail = ["resume-after-actual-exit", "75", str(started["new_wait_limit_seconds"])]
    assert len(argv) == 7 and argv[1:3] == ["-B", "-u"] and argv[-3:] == expected_tail
    assert (A.ROOT / argv[3]).resolve() == helper
    assert type(started["new_wait_limit_seconds"]) is int and started["new_wait_limit_seconds"] > 0
    actual = subprocess.check_output(["/bin/ps", "-ww", "-p", str(new_pid), "-o", "command="],
                                     text=True, timeout=5).strip()
    cwd = subprocess.check_output(["lsof", "-a", "-p", str(new_pid), "-d", "cwd", "-Fn"],
                                  text=True, timeout=5).splitlines()
    assert [row[1:] for row in cwd if row.startswith("n")] == [str(A.ROOT)]
    assert actual == " ".join(argv), "live argv must match the pinned Cross26 resume helper"
    assert A.process_identity(new_pid) == native_identity and A.pin(started_path) == started_ref

    pair.CROSS_PID = new_pid
    path = pair.HOME / "QUEUE_REATTACH.json"
    item = {"at": A.now(), "old_financial_pid": own_pid, "old_cross_pid": gone,
            "both_old_waiters_exited": True, "prior_financial_wait_exit": 75,
            "prior_fiscal_wait": A.pin(pair.HOME / "queue_wait.log"), "prior_fiscal_exit": A.pin(prior_fiscal_exit),
            "prior_cross_terminal": prior_ref, "prior_cross_blocker": prior["first_timeout"],
            "native_cross_restart_pid": new_pid, "native_cross_restart_identity": list(native_identity),
            "native_cross_restart_command": actual, "recorded_cross_helper_argv": argv,
            "cross_helper": started["helper"], "cross_wait002_started": started_ref,
            "exact_cross_preflight": old["cross_frozen_preflight"], "exact_cross_runner": old["cross_runner"],
            "fiscal_staging": old["fiscal_staging"], "same_lock_inode": lock.st_ino,
            "fiscal_output_before_reattach": False}
    A.save(path, item)
    queue_wait.note("SAME_SCOPE_CROSS_REATTACH_BOUND", item)
    return queue_wait.main(sha)


if __name__ == "__main__":
    digest, = sys.argv[1:]
    raise SystemExit(main(digest))

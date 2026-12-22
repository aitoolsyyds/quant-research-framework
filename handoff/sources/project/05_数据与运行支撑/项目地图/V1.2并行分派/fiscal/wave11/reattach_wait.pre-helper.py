"""Reattach this fiscal reservation to the verified restart of the same Cross26 waiter."""
from pathlib import Path
import subprocess
import sys

import queue_wait
import run_pair as pair

A = pair.A


def main(new_pid, sha):
    old = A.read(pair.HOME / "INITIAL_WAITER_IDENTITIES.json")
    own_pid = old["financial_waiter"]["pid"]
    gone = old["cross_old_waiter"]["pid"]
    assert int((pair.HOME / "queue_wait.exit").read_text()) == 75
    assert "CROSS26_RESERVATION_HAS_NO_PASS" in (pair.HOME / "queue_wait.log").read_text()
    assert A.process_identity(own_pid) is None and A.process_identity(gone) is None
    assert not pair.RUN.exists() and not (pair.HOME / "VERIFICATION.json").exists()
    assert old["fiscal_staging"] == A.pin(pair.STAGING) and old["fiscal_staging"]["sha256"] == sha
    runner = A.checked(old["cross_runner"])
    plan = A.read(A.checked(old["cross_frozen_preflight"]))
    assert plan["task"] == pair.CROSS_SCOPE and plan["frozen_expected_keys"] == 15808
    blocker = pair.CROSS / "QUEUE_BLOCKER.json"
    original_blocker = A.read(blocker)
    assert not original_blocker["ready_to_try_existing_lease"]
    identity = A.process_identity(new_pid)
    assert new_pid not in (own_pid, gone) and identity
    actual = subprocess.check_output(["/bin/ps", "-ww", "-p", str(new_pid), "-o", "command="],
                                     text=True, timeout=5).strip()
    names = (str(runner), str(runner.relative_to(A.ROOT)))
    assert any(actual.endswith(name + " " + actual.split()[-1]) for name in names)
    assert actual.split()[-1].isdigit()
    pair.CROSS_PID = new_pid
    path = pair.HOME / "QUEUE_REATTACH.json"
    item = {"at": A.now(), "old_financial_pid": own_pid, "old_cross_pid": gone,
            "both_old_waiters_exited": True, "prior_financial_wait_exit": 75,
            "prior_fiscal_wait": A.pin(pair.HOME / "queue_wait.log"),
            "prior_cross_blocker": A.pin(blocker), "native_cross_restart_pid": new_pid,
            "native_cross_restart_identity": identity, "native_cross_restart_command": actual,
            "exact_cross_preflight": old["cross_frozen_preflight"], "fiscal_staging": old["fiscal_staging"],
            "fiscal_output_before_reattach": False}
    A.save(path, item)
    queue_wait.note("SAME_SCOPE_CROSS_REATTACH_BOUND", item)
    return queue_wait.main(sha)


if __name__ == "__main__":
    pid, digest = sys.argv[1:]
    raise SystemExit(main(int(pid), digest))

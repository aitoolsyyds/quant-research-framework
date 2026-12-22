"""Check the selected runner's gates without taking locks or opening numeric data."""
from copy import deepcopy
from unittest.mock import patch

import audit
import isolated_pair as runner


def refused(action, expected):
    try:
        action()
    except AssertionError as exc:
        assert expected in str(exc), str(exc)
    else:
        raise AssertionError(f"Expected refusal: {expected}")


def main():
    sha = audit.pin(runner.PLAN)["sha256"]
    _, real = runner.verify_plan(audit.APR, sha)
    refused(lambda: runner.ensure_handoff(audit.APR, real), "ORIGINAL_QUEUE_PAUSE_NOT_OBSERVED")
    copied = audit.scheduler_capture(audit.WORK / "copied_state")
    with patch.object(audit, "scheduler_capture", lambda: copied), \
            patch.object(audit, "process_identity", lambda _pid: None):
        for key in audit.TASKS:
            runner.verify_plan(key, sha)
            assert runner.ensure_handoff(key, real) == copied
    pending = deepcopy(copied)
    pending["tasks"][audit.EXCLUDED] = real["original_exclusion_row"]
    with patch.object(audit, "scheduler_capture", lambda: pending), \
            patch.object(audit, "process_identity", lambda _pid: None):
        refused(lambda: runner.ensure_handoff(audit.JUN, real), "FORMALLY_ACCEPTED_201708_09_NOT_EXCLUDED")
    with patch.object(audit, "scheduler_capture", lambda: copied), \
            patch.object(audit, "process_identity", lambda pid: (pid, "simulated-remaining-owner")):
        refused(lambda: runner.ensure_handoff(audit.JUN, real), "ORIGINAL_OWNER_OR_WORKER_REMAINS")
    assert not (audit.WORK / "isolated_runs").exists()
    print({"status": "PASS", "real_path_refused": "ORIGINAL_QUEUE_PAUSE_NOT_OBSERVED",
           "two_pairs_accepted_on_copy": len(audit.TASKS), "formal_target_missing_hold_refused": True,
           "remaining_owner_refused": True, "launched_runs": 0})


if __name__ == "__main__":
    main()

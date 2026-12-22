"""Continue 51/2023 with reattach evidence after the original waiter really exits."""
import argparse
import fcntl
import os
from pathlib import Path
import sys
import time

sys.dont_write_bytecode = True
import observe_reattach as O

W, R, S = O.W, O.R, O.S


def candidate_order(reservations, *, read_only):
    proof = O.observe()
    st = R.LOCK.stat()
    proof["monthly"] = W.monthly(W.process_list(), st, reservations, read_only=read_only)
    cross, fiscal = proof["cross26"], proof["fiscal"]
    cross["active"] = cross["old_active"] + cross["new_active"] + cross["retry_active"]
    fiscal["active"] = fiscal["old_active"] + fiscal["new_active"] + fiscal["recovery"]["active"]
    board = proof["board_successor"]
    if board:
        cross["active"] += board["active"]
        cross["state"], cross["ready"] = board["state"], board["ready"]
        fiscal_board = proof["board_fiscal"]
        fiscal["active"] += fiscal_board["active"]
        fiscal["state"], fiscal["ready"] = fiscal_board["state"], fiscal_board["ready"]
    for stage in (cross, fiscal):
        stage["pending"] = None if stage["ready"] or stage["active"] else stage["state"]
    proof["shared_lock"] = {k: proof["lock"][k] for k in ("path", "device", "inode")}
    proof["openers"] = proof["lock"]["openers"]
    proof["ready"] = all(proof[k]["ready"] for k in ("technical", "cross26", "fiscal", "monthly")) and not any(
        int(pid) != os.getpid() for pid in proof["openers"]["openers"])
    return proof


def initial_owner_terminal():
    terminal = W.HERE / "wait.exit"
    owner_code = O.exit_if(terminal)
    assert owner_code in (1, 75), "EARLIER_DAILY6_WAITER_HAS_NO_SUPPORTED_ACTUAL_EXIT"
    initial, = [p for p in W.lines(W.HERE / "ACTIVITY.jsonl")
                if p.get("event") == "DAILY6_OBSERVING_AFTER_EXISTING_PREDECESSORS" and p.get("pid") == 90850]
    assert all(O.pid_tools.process_identity(pid) is None for pid in (initial["pid"], 90845)), \
        "EARLIER_DAILY6_OWNER_STILL_LIVE"
    assert not (W.RUN / "state").exists() and not (W.RUN / "HEAVY_ADMISSION.json").exists()
    assert not (W.RUN / "oracle").exists() and not (W.HERE / "RESULT.json").exists()
    passive_exit = W.HERE / "cutover.exit"
    assert O.pid_tools.process_identity(10240) is None and O.pid_tools.process_identity(10239) is None, \
        "EARLIER_PASSIVE_CUTOVER_STILL_LIVE"
    passive_code = O.exit_if(passive_exit)
    assert passive_code in (1, 75), \
        "EARLIER_PASSIVE_CUTOVER_HAS_NO_ACTUAL_NONZERO"
    owner_log, passive_log = W.HERE / "wait.stderr", W.HERE / "cutover.stderr"
    if owner_code == 1:
        failure = owner_log.read_text()
        assert 'cross_state = cross(rows, st, tech)' in failure and (
            'assert evidence["status"] == "ISOLATED_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED"' in failure
        ), "EARLIER_DAILY6_OWNER_EXIT_1_HAS_NO_CONFIRMED_READ_ONLY_CAUSE"
    if passive_code == 1:
        assert "AssertionError: EARLIER_DAILY6_WAITER_HAS_NO_ACTUAL_75" in passive_log.read_text(), \
            "EARLIER_PASSIVE_EXIT_1_HAS_NO_CONFIRMED_ADMISSION_CAUSE"
    return dict(native_wait_exit=S.pin(terminal), native_wait_code=owner_code, old_pid=initial["pid"],
                old_own_native_runs=0, native_wait_log=O.receipt(owner_log), earlier_passive_pid=10240,
                earlier_passive_code=passive_code, earlier_passive_exit=S.pin(passive_exit),
                earlier_passive_log=O.receipt(passive_log))


def prior_board_wait_terminal():
    log = W.HERE / "ACTIVITY.jsonl"
    rows = W.lines(log)
    start, = [row for row in rows if row["event"] == "DAILY6_OBSERVING_AFTER_EXISTING_PREDECESSORS"
              and row["pid"] == 31825 and row["scope"] == W.TASK]
    terminal = W.HERE / "cutover-board-wait.exit"
    assert O.exit_if(terminal) == 75, "PRIOR_BOARD_WAITER_HAS_NO_ACTUAL_WAIT_ONLY_EXIT"
    assert all(O.pid_tools.process_identity(pid) is None for pid in (31824, 31825)), "PRIOR_BOARD_WAITER_STILL_LIVE"
    events = [row for row in rows if row["at"] > start["at"]]
    blocked = [row for row in events if row["event"] == "WAIT_ENDED_WITHOUT_PRODUCTION"]
    assert not [row for row in events if row["event"] == "SHARED_HEAVY_ACQUIRED"]
    assert len(blocked) == 1, "PRIOR_BOARD_WAITER_NO_WAIT_ONLY_RECEIPT"
    proof = W.checked(blocked[0]["waiting_proof"])
    assert proof["scope"] == W.TASK and not proof["ready"] and not proof["production_launched"]
    assert not (W.RUN / "HEAVY_ADMISSION.json").exists()
    return dict(earlier_board_waiter_pid=31825, exit=S.pin(terminal), blocker=blocked[0]["waiting_proof"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seconds", type=int)
    parser.add_argument("grace", type=int)
    parser.add_argument("--wait-for-old-owner", type=int)
    parser.add_argument("--wait-for-prior-board-wait", type=int)
    terms = parser.parse_args()
    if terms.wait_for_old_owner is not None:
        deadline = time.monotonic() + terms.wait_for_old_owner
        while not all((W.HERE / f).is_file() for f in ("wait.exit", "cutover.exit")) and time.monotonic() < deadline:
            time.sleep(min(20, max(0, deadline - time.monotonic())))
        if not all((W.HERE / f).is_file() for f in ("wait.exit", "cutover.exit")):
            return 75
    old = initial_owner_terminal()
    board_wait = None
    if terms.wait_for_prior_board_wait is not None:
        deadline = time.monotonic() + terms.wait_for_prior_board_wait
        previous_exit = W.HERE / "cutover-board-wait.exit"
        while not previous_exit.is_file() and time.monotonic() < deadline:
            time.sleep(min(20, max(0, deadline - time.monotonic())))
        if not previous_exit.is_file():
            return 75
        board_wait = prior_board_wait_terminal()
    with (W.HERE / "queue-owner.lock").open("a+b") as local:
        fcntl.flock(local, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert initial_owner_terminal() == old
        if board_wait:
            assert prior_board_wait_terminal() == board_wait
        W.bind_runtime()
        W.observe = candidate_order
        W.journal("DAILY6_REATTACH_OBSERVER_CUTOVER", old=old, prior_board_wait=board_wait,
                  observer=S.pin(Path(__file__).with_name("observe_reattach.py")))
        return W.run_wait(terms.seconds, terms.grace)


if __name__ == "__main__":
    raise SystemExit(main())

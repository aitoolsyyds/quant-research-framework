"""Record the same production inode being reacquired after the Cross14 parent exits."""
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import sys
import time

import board144 as board

WORK = board.HERE
WAIT = WORK / "continuation_wait/WAIT.json"
RELEASE = WAIT.with_name("SAME_INODE_RELEASE.json")


def read_success(directory, task, keys, samples):
    wait_path = directory / "continuation_wait/WAIT.json"
    result_path = directory / "NATIVE_RESULT.json"
    wait_ref, result_ref = map(board.pin, (wait_path, result_path))
    wait, result = map(board.doc, (wait_ref, result_ref))
    assert wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
    started = board.doc(wait["launch"])
    assert wait["launch"] == board.pin(wait_path.with_name("LAUNCH.json"))
    assert wait["stdout"] == board.pin(wait_path.with_name("native.stdout"))
    assert wait["stderr"] == board.pin(wait_path.with_name("native.stderr"))
    assert board.doc(wait["stdout"]) == result
    assert result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED" and result["task"] == task
    assert result["keys"] == keys and result["fixed_state_samples"] == samples and result["formal_credit"] == 0
    assert set(result["native_terminals"]) == {"compute", "check"}
    acquired = board.doc(result["acquisition"])
    closed = board.doc(result["leaving"])
    assert result["acquisition"] == board.pin(directory / "LOCK_ACQUIRED.json")
    assert result["leaving"] == board.pin(directory / "LEAVING_LOCK.json")
    assert acquired["pid"] == closed["pid"] == wait["pid"] == started["pid"]
    assert closed["acquisition"] == result["acquisition"] and acquired["slot"] == started["slot"]
    assert board.previous.clock(acquired["at"]) <= board.previous.clock(closed["at"]) <= board.previous.clock(wait["at"])
    identity = {key: result["lock_after"][key] for key in ("path", "device", "inode")}
    assert identity["path"] == str(board.prior.LOCK) and wait["pid"] not in result["lock_after"]["observed_open_pids"]
    assert all(acquired[key] == closed[key] == identity[key] for key in ("device", "inode"))
    for references in result["native_terminals"].values():
        reference, = references
        terminal = board.doc(reference)
        assert terminal["source"] == "OWN_SUBPROCESS_WAIT" and terminal["native_exit"] == 0
        assert terminal["reason"] is None and terminal["pid"] not in result["lock_after"]["observed_open_pids"]
    return identity, wait, wait_ref, result_ref


def read_close():
    identity, wait, wait_ref, result_ref = read_success(WORK, board.TASK, board.KEYS, board.SAMPLES)
    if RELEASE.is_file():
        existing = board.doc(board.pin(RELEASE))
        assert existing["native_parent_wait"] == wait_ref and existing["verification"] == result_ref
        assert all(existing[key] == value for key, value in identity.items())
        assert existing["acquired"] is existing["closed"] is True
        return
    with Path(identity["path"]).open("rb") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        observed = os.fstat(lease.fileno())
        assert (observed.st_dev, observed.st_ino) == (identity["device"], identity["inode"])
        acquired = datetime.now(timezone.utc)
    closed = datetime.now(timezone.utc)
    assert board.previous.clock(wait["at"]) <= acquired <= closed
    board.publish(RELEASE, {**identity, "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                  "acquired": True, "closed": True, "acquired_at": acquired.isoformat(), "closed_at": closed.isoformat(),
                  "native_parent_wait": wait_ref, "verification": result_ref})


def follow(parent):
    assert os.environ.get("CODEX_THREAD_ID") == board.prior.COORDINATOR
    with (WORK / "close_after_cross.lock").open("a") as marker:
        try:
            fcntl.flock(marker.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("CROSS26_CLOSE_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_ACTUAL_CROSS144_PARENT pid={os.getpid()} follower={parent}", flush=True)
        deadline = time.monotonic() + 14_400
        while time.monotonic() < deadline:
            if WAIT.is_file():
                try:
                    read_close()
                except BlockingIOError:
                    time.sleep(3)
                    continue
                print(board.pin(RELEASE), flush=True)
                return 0
            try:
                os.kill(parent, 0)
            except ProcessLookupError:
                if not WAIT.is_file():
                    raise RuntimeError("CROSS144_FOLLOWER_EXITED_WITHOUT_ACTUAL_WAIT")
                continue
            time.sleep(5)
        raise TimeoutError("CROSS144_ACTUAL_WAIT_UNOBSERVED")


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

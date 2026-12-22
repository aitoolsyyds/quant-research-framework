"""Start the sealed Cross26 segment only after the actual technical handoff."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
import subprocess
import sys
import time

import board144 as board

WORK = board.HERE


def wait_for_slot(technical_follower):
    receipt = WORK.parent.parent / "technical/wave19_next_coverage/SUPPLEMENT_RESULT.json"
    deadline = time.monotonic() + 14_400
    command = [sys.executable, "-B", str(board.ENTRY), "slot-template"]
    while time.monotonic() < deadline:
        if receipt.is_file():
            handoff = board.doc(board.pin(receipt))
            if handoff["status"] != "PASS_BOTH_SUPPLEMENTS":
                raise RuntimeError(f"TECHNICAL_HANDOFF_REFUSED_{handoff['status']}")
            preflight = subprocess.run(command, capture_output=True, text=True, timeout=90, check=False)
            if preflight.returncode == 0:
                return json.loads(preflight.stdout)
            if preflight.returncode != 75:
                raise RuntimeError(preflight.stdout + preflight.stderr)
        try:
            os.kill(technical_follower, 0)
        except ProcessLookupError:
            if not receipt.is_file():
                raise RuntimeError("TECHNICAL_FOLLOWER_EXITED_WITHOUT_SUPPLEMENT_RECEIPT")
        time.sleep(5)
    raise TimeoutError("TECHNICAL_PRODUCTION_HANDOFF_UNOBSERVED")


def follow(technical_follower):
    assert os.environ.get("CODEX_THREAD_ID") == board.prior.COORDINATOR
    with (WORK / "moderator_follow_tech.lock").open("a") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("CROSS26_TECH_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_TECHNIQUE265_HANDOFF pid={os.getpid()} supplement_pid={technical_follower}", flush=True)
        slot = wait_for_slot(technical_follower)
        assert not board.SLOT.exists() and not board.NATIVE.exists() and not board.OWNER.exists()
        start = datetime.now(timezone.utc)
        assert board.previous.clock(slot["prerequisites"]["coordinator_start_after"]) <= start
        board.publish(board.SLOT, {**slot, "start_at": start.isoformat(),
                                  "end_at": (start + timedelta(minutes=15)).isoformat()})
        slot_pin = board.pin(board.SLOT)
        command = [sys.executable, "-B", "-u", str(board.ENTRY), "run", "--slot-sha256", slot_pin["sha256"]]
        record_dir = WORK / "continuation_wait"
        record_dir.mkdir()
        with (record_dir / "native.stdout").open("xb") as stdout, (record_dir / "native.stderr").open("xb") as stderr:
            worker = subprocess.Popen(command, stdout=stdout, stderr=stderr)
            launched = {"pid": worker.pid, "argv": command, "at": datetime.now(timezone.utc).isoformat(),
                        "slot": slot_pin}
            board.publish(record_dir / "LAUNCH.json", launched)
            status = worker.wait()
        board.publish(record_dir / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": status,
                      "pid": worker.pid, "at": datetime.now(timezone.utc).isoformat(),
                      "launch": board.pin(record_dir / "LAUNCH.json"),
                      "stdout": board.pin(record_dir / "native.stdout"),
                      "stderr": board.pin(record_dir / "native.stderr")})
        return status


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

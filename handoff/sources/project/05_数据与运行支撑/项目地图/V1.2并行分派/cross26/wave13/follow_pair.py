"""Give the next reserved Cross26 segment its existing slot after actual pair posting."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
import subprocess
import sys
import time

import board128 as board


def follow(predecessor):
    assert os.environ.get("CODEX_THREAD_ID") == board.prior.COORDINATOR
    with (board.HERE / "follow_pair.lock").open("a") as owner:
        try:
            fcntl.flock(owner.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("CROSS26_PAIR_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_FORMAL_DAY_MONTH_PAIR pid={os.getpid()} acceptance_pid={predecessor}", flush=True)
        deadline = time.monotonic() + 3600
        receipt = board.ACCEPTED / "FORMAL_POST.json"
        while True:
            if receipt.is_file():
                try:
                    posted = json.loads(receipt.read_bytes())
                except json.JSONDecodeError:
                    time.sleep(1)
                    continue
                assert posted["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("FORMAL_DAY_MONTH_POST_UNOBSERVED")
            try:
                os.kill(predecessor, 0)
            except ProcessLookupError:
                if not receipt.is_file():
                    raise RuntimeError("DAY_MONTH_ACCEPTOR_GONE_BEFORE_FORMAL_POST")
            time.sleep(5)

        if board.SLOT.exists() or board.NATIVE.exists() or board.OWNER.exists():
            raise RuntimeError("CROSS26_ALREADY_HAS_SLOT_OR_OWNER")
        final = board.prepare(write=True)
        assert final["task"] == board.TASK and final["owner"] == str(board.OWNER)
        start = datetime.now(timezone.utc)
        assert board.clock(final["prerequisites"]["formal_at"]) <= start
        slot = dict(issuer_chat=os.environ["CODEX_THREAD_ID"], decision="RUN_THIS_SEGMENT_IN_EXISTING_QUEUE",
                    task=board.TASK, output_owner=str(board.OWNER), prepared_plan=final["prepared_plan"],
                    launcher=final["launcher"], continuation_contract=final["continuation_contract"],
                    prerequisites=final["prerequisites"], queue_order=final["queue_order"],
                    start_at=start.isoformat(), end_at=(start + timedelta(minutes=15)).isoformat())
        board.publish(board.SLOT, slot)
        pin = board.pin(board.SLOT)
        run = [sys.executable, "-B", "-u", str(board.ENTRY), "run", "--slot-sha256", pin["sha256"]]
        ref_dir = board.HERE / "continuation_wait"
        ref_dir.mkdir()
        with (ref_dir / "native.stdout").open("xb") as stdout, (ref_dir / "native.stderr").open("xb") as stderr:
            child = subprocess.Popen(run, stdout=stdout, stderr=stderr)
            launched = dict(pid=child.pid, argv=run, at=datetime.now(timezone.utc).isoformat(), slot=pin)
            board.publish(ref_dir / "LAUNCH.json", launched)
            native_exit = child.wait()
        board.publish(ref_dir / "WAIT.json", dict(source="ACTUAL_PARENT_WAIT", native_exit=native_exit, pid=child.pid,
                      at=datetime.now(timezone.utc).isoformat(), launch=board.pin(ref_dir / "LAUNCH.json"),
                      stdout=board.pin(ref_dir / "native.stdout"), stderr=board.pin(ref_dir / "native.stderr")))
        print(json.dumps({"task": board.TASK, "native_exit": native_exit, "slot": pin}), flush=True)
        return native_exit


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

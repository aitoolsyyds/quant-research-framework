"""Dispatch the frozen fiscal pair only after Cross26 publishes real native waits."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import wave20_run as work

A = work.A


def publish(path, value):
    with path.open("x", encoding="utf-8") as fp:
        json.dump(value, fp, ensure_ascii=False, indent=2)
        fp.write("\n")
        fp.flush()
        os.fsync(fp.fileno())
    assert A.read(path) == value
    return A.pin(path)


def cross_proof(wait_path):
    wait = A.read(wait_path)
    assert wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
    release = work.CROSS_PROOF
    if release.is_file():
        sealed = A.read(release)
        assert sealed["native_parent_wait"] == A.pin(wait_path)
        assert sealed["verification"] == A.pin(work.CROSS / "NATIVE_RESULT.json")
        return
    verified = work.CROSS / "NATIVE_RESULT.json"
    result = A.read(verified)
    launch = work.checked(wait["launch"])
    controller = work.checked(result["acquisition"])
    assert work.checked(wait["stdout"]) == result and wait["pid"] == launch["pid"] == controller["pid"]
    identity = work.R.lock_ref()
    assert all(controller[key] == identity[key] for key in ("device", "inode"))
    with Path(identity["path"]).open("rb") as fd:
        fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        stat = os.fstat(fd.fileno())
        assert (stat.st_dev, stat.st_ino) == (identity["device"], identity["inode"])
        acquired = datetime.now(timezone.utc)
    closed = datetime.now(timezone.utc)
    assert datetime.fromisoformat(wait["at"]) <= acquired <= closed
    publish(release, {**identity, "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True,
                     "closed": True, "acquired_at": acquired.isoformat(), "closed_at": closed.isoformat(),
                     "native_parent_wait": A.pin(wait_path), "verification": A.pin(verified)})


def checked_command(argv, timeout):
    run = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, check=False)
    if run.returncode:
        print(run.stdout, file=sys.stderr, end="")
        print(run.stderr, file=sys.stderr, end="")
    run.check_returncode()
    return json.loads(run.stdout)


def follow(prior):
    assert os.environ.get("CODEX_THREAD_ID") == work.ISSUER
    with (work.WAVE / "follow_cross.lock").open("a") as lease:
        try:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("FISCAL_WAVE20_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_ACTUAL_CROSS128_RELEASE pid={os.getpid()} predecessor_pid={prior}", flush=True)
        wait_path = work.CROSS / "continuation_wait/WAIT.json"
        end = time.monotonic() + 3600
        while time.monotonic() < end:
            if wait_path.is_file():
                try:
                    cross_proof(wait_path)
                except (BlockingIOError, json.JSONDecodeError):
                    time.sleep(3)
                    continue
                break
            try:
                os.kill(prior, 0)
            except ProcessLookupError:
                if not wait_path.is_file():
                    raise RuntimeError("CROSS128_PARENT_MISSING_BEFORE_REAL_WAIT_RECEIPT")
            time.sleep(3)
        else:
            raise TimeoutError("CROSS128_TERMINAL_NOT_OBSERVED")

        assert not work.ORDER.exists() and not work.STAGING.exists() and not work.RUN.exists()
        work.HOME.mkdir(exist_ok=True)
        entry = [str(A.PYTHON), "-B", "-u", str(work.CODE)]
        stage = checked_command(entry + ["stage"], 60)
        saved = work.checked(stage)
        assert stage == A.pin(work.STAGING) and saved["scope"] == work.SCOPE
        start = datetime.now(timezone.utc)
        order = work.order_binding(saved, stage) | {
            "issuer_chat": os.environ["CODEX_THREAD_ID"], "status": "RELEASED_FOR_THIS_SCOPE",
            "start_at": start.isoformat(), "end_at": (start + timedelta(minutes=25)).isoformat()}
        order_ref = publish(work.ORDER, order)
        args = [stage["sha256"], order_ref["sha256"]]
        check = checked_command(entry + ["controller-preflight", *args], 60)
        assert check["status"] == "AUTHORIZED_PREFLIGHT_ONLY"
        print(f"FISCAL_DISPATCH {work.SCOPE}", flush=True)
        status = subprocess.run(entry + ["dispatch", *args], check=False).returncode
        if status == 0:
            subprocess.run(entry + ["controller-release"], check=True, timeout=90)
        return status


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

"""Issue the exact approved technical slot after the actual fiscal adoption."""
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

import run as technical

WORK = Path(__file__).resolve().parent


def wait_for_slot_template(parent):
    expected = technical.FISCAL / "adoption_candidate/FORMAL_ACCEPTANCE.json"
    command = [sys.executable, "-B", "-u", str(technical.ENTRY), "slot-template"]
    deadline = time.monotonic() + 6600
    while time.monotonic() < deadline:
        if expected.is_file():
            try:
                json.loads(expected.read_bytes())
            except json.JSONDecodeError:
                time.sleep(1)
                continue
            candidate = subprocess.run(command, capture_output=True, text=True, timeout=40, check=False)
            if candidate.returncode == 0:
                return json.loads(candidate.stdout)
            if candidate.returncode != 75:
                raise RuntimeError(candidate.stdout + candidate.stderr)
        try:
            os.kill(parent, 0)
        except ProcessLookupError:
            if not expected.is_file():
                raise RuntimeError("WAVE20_ADOPTION_PROCESS_GONE_WITHOUT_FORMAL_RECEIPT")
        time.sleep(5)
    raise TimeoutError("WAVE20_FORMAL_HANDOFF_UNOBSERVED")


def publish(path, record):
    with NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        pending = Path(handle.name)
        try:
            json.dump(record, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
            os.link(pending, path)
        finally:
            pending.unlink()
    assert json.loads(path.read_bytes()) == record
    return sha256(path.read_bytes()).hexdigest()


def follow(parent):
    assert os.environ.get("CODEX_THREAD_ID") == technical.ISSUER
    with (WORK / "follow_fiscal.lock").open("a") as owner:
        try:
            fcntl.flock(owner.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("WAVE19_FISCAL_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_ACTUAL_FISCAL116_ADOPTION pid={os.getpid()} adopt_pid={parent}", flush=True)
        template = wait_for_slot_template(parent)
        assert not technical.SLOT.exists() and not technical.RESULT.exists()
        start = datetime.now(timezone.utc)
        assert technical.clock(template["fiscal"]["formal_at"]) <= start
        digest = publish(technical.SLOT, {**template, "start_at": start.isoformat(),
                         "end_at": (start + timedelta(minutes=10)).isoformat()})
        command = [sys.executable, "-B", "-u", str(technical.ENTRY), "run", "--slot-sha256", digest]
        with (WORK / "native.stdout").open("xb") as stdout, (WORK / "native.stderr").open("xb") as stderr:
            child = subprocess.Popen(command, stdout=stdout, stderr=stderr)
            launch = WORK / "NATIVE_LAUNCH.json"
            publish(launch, {"pid": child.pid, "at": datetime.now(timezone.utc).isoformat(),
                             "argv": command, "slot_sha256": digest})
            status = child.wait()
        publish(WORK / "NATIVE_WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "native_exit": status,
                                           "at": datetime.now(timezone.utc).isoformat(), "launch": technical.P.pin(launch)})
        return status


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

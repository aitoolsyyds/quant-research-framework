"""Wait for the exact Cross14 close, then dispatch the original paired controller."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
CANDIDATE = HERE / "pair_controller_candidate"
CONTROLLER = CANDIDATE / "controller.py"
CROSS_RELEASE = LANES / "cross26/wave14/continuation_wait/SAME_INODE_RELEASE.json"
FORMAL = LANES / "fiscal/wave20/adoption_candidate/FORMAL_ACCEPTANCE.json"
JOB = CANDIDATE / "controller_runs/moderator-after-cross144-152"
ISSUER = "REF_REDACTED"
SCOPES = ["other39-daily6.62.2023", "month61.33.2017"]

sys.path.insert(0, str(CANDIDATE))
from handoff import pin, read
from review import original_functions


def publish_text(path, text):
    with NamedTemporaryFile("w", encoding="utf-8", dir=path.parent) as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
        os.link(handle.name, path)
    assert path.read_text(encoding="utf-8") == text


def publish(path, data):
    publish_text(path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    return pin(path)


def checked_json(command, timeout):
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode != 0:
        raise RuntimeError(result.stdout + result.stderr)
    return json.loads(result.stdout.strip().splitlines()[-1])


def wait_for_cross(parent):
    deadline = time.monotonic() + 14_400
    while time.monotonic() < deadline:
        if CROSS_RELEASE.is_file():
            return checked_json([sys.executable, "-I", "-B", str(CONTROLLER), "preflight"], 80)
        try:
            os.kill(parent, 0)
        except ProcessLookupError:
            if not CROSS_RELEASE.is_file():
                raise RuntimeError("CROSS144_CLOSE_FOLLOWER_EXITED_WITHOUT_RELEASE")
            continue
        time.sleep(5)
    raise TimeoutError("CROSS144_RELEASE_UNOBSERVED")


def dispatch(preflight):
    fiscal = pin(FORMAL)
    assert preflight["status"] == "READY_FOR_CONTROLLER_ISSUANCE_NO_COMPUTE"
    assert preflight["pair"] == SCOPES and not preflight["production_started"]
    assert pin(CROSS_RELEASE) == preflight["cross26_handoff"]["same_inode_release"]
    assert not JOB.exists()
    common = [sys.executable, "-I", "-B", "-u", str(CONTROLLER)]
    args = ["--job", JOB.name, "--formal", str(FORMAL), "--formal-sha256", fiscal["sha256"],
            "--contract-sha256", preflight["contract_sha256"], "--wait-seconds", "180"]
    with (HERE / "MODERATOR_PAIR_DISPATCH.log").open("xb") as log:
        parent = subprocess.Popen([*common, "dispatch", *args], stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 130
        request = JOB / "REQUEST.json"
        while not request.is_file():
            if parent.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("NATIVE_PAIR_REQUEST_ABSENT_OR_DISPATCH_EXITED")
            time.sleep(.5)
        slot = checked_json([*common, "slot-binding", *args], 40)
        assert slot["issuer_chat"] == ISSUER and slot["pair"] == SCOPES
        assert slot["request"] == pin(request) and slot["fiscal_formal"] == fiscal
        assert slot["contract_sha256"] == preflight["contract_sha256"]
        assert slot["cross26_handoff"] == preflight["cross26_handoff"]
        start = datetime.now(timezone.utc)
        issued = publish(JOB / "JOINT_SLOT.json", {**slot, "start_at": start.isoformat(),
                         "end_at": (start + timedelta(minutes=25)).isoformat()})
        publish_text(JOB / "JOINT_SLOT.sha256", issued["sha256"] + "\n")
        return parent.wait()


def review_result():
    original = original_functions()
    _, parent_ref, result_ref, lease = original["native_waits"](JOB, {"daily": SCOPES[0], "month": SCOPES[1]})
    lock = Path(lease["lock"])
    shared = {"path": str(LANES / "v12-heavy.lock"), "device": lease["device"], "inode": lease["inode"]}
    assert str(lock) == shared["path"]
    release = JOB / "SAME_INODE_RELEASE.json"
    if not release.exists():
        with lock.open("rb") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            stat = os.fstat(handle.fileno())
            assert (stat.st_dev, stat.st_ino) == (shared["device"], shared["inode"])
            acquired = datetime.now(timezone.utc)
        closed = datetime.now(timezone.utc)
        assert datetime.fromisoformat(read(Path(parent_ref["path"]))["at"]) <= acquired <= closed
        publish(release, {**shared, "pair_result": result_ref, "parent_actual_wait": parent_ref,
                "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
                "acquired_at": acquired.isoformat(), "closed_at": closed.isoformat()})
    acceptance = checked_json([sys.executable, "-B", str(CANDIDATE / "review.py"), "--job", JOB.name], 300)
    assert acceptance["status"] == "ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED" and not acceptance["formal_write"]
    publish(HERE / "MODERATOR_PAIR_ACCEPTANCE_READY.json", acceptance)


def follow(parent):
    assert os.environ.get("CODEX_THREAD_ID") == ISSUER
    with (HERE / "moderator_follow_cross.lock").open("a") as marker:
        try:
            fcntl.flock(marker.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("WAVE31_CROSS_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_ACTUAL_CROSS144_CLOSE pid={os.getpid()} predecessor={parent}", flush=True)
        preflight = wait_for_cross(parent)
        publish(HERE / "MODERATOR_PAIR_DISPATCH_PREFLIGHT.json", preflight)
        status = dispatch(preflight)
        if status == 0:
            review_result()
        return status


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

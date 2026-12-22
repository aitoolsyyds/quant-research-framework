"""Run the approved August/September fiscal scope after the actual Wave31 posting."""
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
CANDIDATE = HERE / "controller_candidate"
sys.path.insert(0, str(CANDIDATE))
import wave21_run as native

A = native.A
PAIR_JOB = native.handoff.MONTH / "pair_controller_candidate/controller_runs/moderator-after-cross144-152"


def publish(path, value):
    with NamedTemporaryFile("w", encoding="utf-8", dir=path.parent) as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
        os.link(handle.name, path)
    assert A.read(path) == value
    return A.pin(path)


def checked_json(command, timeout):
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    return json.loads(result.stdout.strip().splitlines()[-1])


def handoff_files():
    return {
        "cross_release": native.handoff.CROSS / "continuation_wait/SAME_INODE_RELEASE.json",
        "pair_wait": PAIR_JOB / "WAIT.json",
        "pair_result": PAIR_JOB / "RESULT.json",
        "pair_release": PAIR_JOB / "SAME_INODE_RELEASE.json",
        "pair_formal": native.handoff.PAIR_FORMAL,
    }


def verified_inputs():
    references = {name: A.pin(path) for name, path in handoff_files().items()}
    receipt = A.read(A.checked(references["pair_formal"]))
    assert receipt["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and receipt["repeat_added"] == 0
    assert receipt["pair"] == references["pair_result"] and receipt["parent_actual_wait"] == references["pair_wait"]
    assert receipt["same_inode_release"] == references["pair_release"]
    assert [event["slots"] for event in receipt["events"]] == [[native.handoff.MONTH_SCOPE], [native.handoff.DAILY_SCOPE]]
    assert receipt["counts"] == {
        "MONTH61_formal_axis_current": [659, 18990459],
        "OTHER39_daily6_formal_axis_current": [901, 53766108],
    }
    assert receipt["cross26_handoff"]["same_inode_release"] == references["cross_release"]
    return references


def wait_for_post(parent):
    formal = native.handoff.PAIR_FORMAL
    deadline = time.monotonic() + 14_400
    while time.monotonic() < deadline:
        if formal.is_file():
            return verified_inputs()
        try:
            os.kill(parent, 0)
        except ProcessLookupError:
            if not formal.is_file():
                raise RuntimeError("WAVE31_ADOPTION_EXITED_WITHOUT_FORMAL_RECEIPT")
            continue
        time.sleep(5)
    raise TimeoutError("WAVE31_FORMAL_POST_UNOBSERVED")


def dispatch(references):
    assert not native.RUN.exists() and not (native.BOARD / "LAUNCH.json").exists()
    if native.handoff.REFS.is_file():
        assert A.read(native.handoff.REFS) == references, "EXISTING_HANDOFF_PINS_MISMATCH"
    else:
        publish(native.handoff.REFS, references)
    command = [sys.executable, "-B", "-u", str(native.CODE)]
    staged = A.pin(native.STAGING) if native.STAGING.is_file() else checked_json([*command, "stage"], 120)
    assert staged == A.pin(native.STAGING)
    binding = checked_json([*command, "slot-template"], 120)
    assert binding["scope"] == native.SCOPE and binding["schema"] == native.ORDER_SCHEMA
    assert binding["staging"] == staged and binding["queue_order"] == native.handoff.CHAIN
    assert binding["predecessors"]["pair_formal"] == references["pair_formal"]
    if native.ORDER.is_file():
        chosen = A.pin(native.ORDER)
        recorded = A.read(A.checked(chosen))
        assert {key: recorded[key] for key in binding} == binding
    else:
        start = datetime.now(timezone.utc)
        assert native.handoff.clock(binding["predecessors"]["cross_release_at"]) <= start
        chosen = publish(native.ORDER, {**binding, "issuer_chat": native.ISSUER, "status": "RELEASED_FOR_THIS_SCOPE",
                         "start_at": start.isoformat(), "end_at": (start + timedelta(minutes=25)).isoformat()})
    args = [staged["sha256"], chosen["sha256"]]
    preflight = checked_json([*command, "controller-preflight", *args], 120)
    assert preflight["status"] == "AUTHORIZED_PREFLIGHT_ONLY" and preflight["order"] == chosen
    assert not preflight["production_started"] and not preflight["lock_attempted"]
    preflight_path = native.HOME / "MODERATOR_FISCAL_CONTROLLER_PREFLIGHT.json"
    if preflight_path.is_file():
        assert A.read(preflight_path) == preflight, "EXISTING_PREFLIGHT_DIFFERS"
    else:
        publish(preflight_path, preflight)
    status = subprocess.run([*command, "dispatch", *args], check=False).returncode
    if status != 0:
        return status
    checked_json([*command, "controller-release"], 180)
    return subprocess.run([sys.executable, "-B", "-u", str(CANDIDATE / "follow_adoption.py")], check=False).returncode


def follow(parent):
    assert os.environ.get("CODEX_THREAD_ID") == native.ISSUER
    with (HERE / "moderator_follow_wave31.lock").open("a") as marker:
        try:
            fcntl.flock(marker.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("FISCAL_WAVE21_ALREADY_WAITING_FOR_WAVE31", flush=True)
            return 75
        print(f"WAITING_FOR_WAVE31_FORMAL_POST pid={os.getpid()} predecessor={parent}", flush=True)
        return dispatch(wait_for_post(parent))


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

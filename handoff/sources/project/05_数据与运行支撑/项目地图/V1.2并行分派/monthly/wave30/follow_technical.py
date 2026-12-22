"""Hand the reserved slot to the native daily/monthly controller once."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
PARALLEL = HERE.parents[1]
TECH = PARALLEL / "technical/wave18_next_coverage"
CONTROLLER = HERE / "pair_controller_candidate/controller.py"
RUN = CONTROLLER.parent / "controller_runs" / "moderator-after-technical-195267-195523"
FISCAL = HERE / "MODERATOR_ACTUAL_FISCAL114_GATE.json"
CANDIDATES = (195267, 195523)
CONTROLLER_CHAT = "REF_REDACTED"


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def actual_technical_ready():
    journal = TECH / "TRIALS.jsonl"
    if not journal.is_file():
        return False
    try:
        events = list(map(json.loads, journal.read_bytes().splitlines()))
    except json.JSONDecodeError:
        return False
    if not any(row["event"] == "ALL_NATIVE_READBACKS_CONFIRMED" for row in events):
        return False
    if events[-1]["event"] != "LOCK_CLOSING":
        return False
    lock = PARALLEL / "v12-heavy.lock"
    opener = subprocess.run(["lsof", "-Fp", str(lock)], capture_output=True, check=False)
    assert opener.returncode in (0, 1)
    if opener.stdout:
        return False
    for native in CANDIDATES:
        path = TECH / f"2010_03_{native}"
        exit_receipt = read(path / "native" / f"{native}_isolated_check" / "check.exit.json")
        summary = read(path / "READBACK.json")
        assert exit_receipt["native_exit"] == 0 and exit_receipt["reason"] is None
        assert summary["structure_differences"] == summary["numeric_differences"] == 0
        assert summary["record"]["native"] == native and summary["record"]["keys"] == 79632
        for ref in (summary["record"]["ready"], summary["source_frame"]):
            assert digest(Path(ref["path"])) == ref["sha256"]
    return True


def verify_supplement(native):
    out = TECH / f"2010_03_{native}/independent_arithmetic/SUMMARY.json"
    if out.exists():
        return {"native": native, "existing_status": read(out)["status"]}
    script = TECH / "verify_supplement.py"
    argv = [sys.executable, "-B", "-u", str(script), "verify", str(native)]
    with (HERE / f"technical_{native}_supplement.log").open("xb") as log:
        try:
            result = subprocess.run(argv, stdout=log, stderr=subprocess.STDOUT, check=False, timeout=180)
        except subprocess.TimeoutExpired:
            return {"native": native, "status": "SUPPLEMENT_TIMED_OUT"}
    return {"native": native, "exit": result.returncode}


def command(action):
    initial = read(FISCAL)["argv"]
    assert initial[4] == str(CONTROLLER) and initial[5] == "check-fiscal"
    return [*initial[:5], action, *initial[6:]]


def dispatch():
    receipt = read(FISCAL)
    assert receipt["status"] == "ACTUAL_FISCAL114_GATE_ACCEPTED"
    preflight = subprocess.run(command("check-fiscal"), check=True, capture_output=True, text=True, timeout=30)
    assert json.loads(preflight.stdout) == receipt["gate"]
    assert os.environ.get("CODEX_THREAD_ID") == CONTROLLER_CHAT
    assert not RUN.exists()
    args = ["--job", RUN.name, "--wait-seconds", "120"]
    with (HERE / "pair_dispatch.log").open("xb") as log:
        controller = subprocess.Popen(command("dispatch") + args, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 95
            request = RUN / "REQUEST.json"
            while not request.is_file():
                if controller.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("PAIR_NATIVE_REQUEST_ABSENT_OR_DISPATCH_EXITED")
                time.sleep(.2)
            reply = subprocess.run(command("slot-binding") + args, check=True, capture_output=True, text=True, timeout=20)
            slot = json.loads(reply.stdout)
            start = datetime.now(timezone.utc)
            assert slot["issuer_chat"] == CONTROLLER_CHAT
            assert slot["pair"] == ["other39-daily6.61.2023", "month61.31.2017"]
            slot |= {"start_at": start.isoformat(), "end_at": (start + timedelta(minutes=25)).isoformat()}
            ticket = RUN / "JOINT_SLOT.json"
            with ticket.open("x", encoding="utf-8") as output:
                json.dump(slot, output, ensure_ascii=False, indent=2)
                output.write("\n")
            with (RUN / "JOINT_SLOT.sha256").open("x", encoding="utf-8") as marker:
                marker.write(digest(ticket)+"\n")
        except Exception:
            # The original parent owns timeout and terminal receipts for this request.
            print("PAIR_SLOT_ISSUE_FAILED_PRESERVE_NATIVE_REQUEST", file=sys.stderr, flush=True)
            raise
        return controller.wait()


def wait_and_launch():
    assert os.environ.get("CODEX_THREAD_ID") == CONTROLLER_CHAT
    with (HERE / "pair_wait.lock").open("a") as owner:
        try:
            fcntl.flock(owner.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("PAIR_WAITER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_TECHNICAL_READBACKS pid={os.getpid()}", flush=True)
        end = time.monotonic() + 5400
        while not actual_technical_ready():
            if time.monotonic() >= end:
                raise TimeoutError("PAIR_TECHNICAL_WAIT_EXPIRED")
            time.sleep(10)
        with ThreadPoolExecutor(max_workers=2) as pool:
            for result in pool.map(verify_supplement, CANDIDATES):
                print(json.dumps(result), flush=True)
        return dispatch()


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] in (["inspect"], ["wait"])
    if sys.argv[1] == "inspect":
        print(json.dumps({"technical_completed": actual_technical_ready(), "native_pair_created": RUN.exists()}))
    else:
        raise SystemExit(wait_and_launch())

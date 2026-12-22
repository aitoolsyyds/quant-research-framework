"""Wait for the real Cross16 release, then run the sealed Wave24 controller."""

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
LANES = HERE.parents[1]
CROSS = LANES / "cross26/wave16_frozen_176_184_candidate/attempt-001/continuation_wait"
PREVIOUS = HERE.parent / "wave23_candidate/adoption_candidate/FINAL_READBACK.json"
ATTEMPT = HERE / "attempt-001"
SCOPE = "fiscal162.202002.202003"
OWNER = "REF_REDACTED"
DRIVER = HERE / "managed.py"
ADOPTION = HERE / "adoption_candidate/adopt.py"


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def run(entry, *args, timeout=700, result=False):
    command = [sys.executable, "-B", str(entry), *args]
    proc = subprocess.run(command, text=True, capture_output=True, timeout=timeout)
    if proc.stdout:
        print(proc.stdout.strip()[:1400], flush=True)
    require(proc.returncode == 0, f"{entry.name} {args[:2]} actual exit {proc.returncode}: {proc.stderr[-1800:]}")
    if result:
        # The original controller can print human-readable check output first.
        stdout = proc.stdout.strip()
        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            return json.loads(stdout.splitlines()[-1])


def main():
    require(os.environ.get("CODEX_THREAD_ID") == OWNER, "USE_ORIGINAL_COORDINATOR_CHAT")
    with (HERE / "moderator_chain_waiter.lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(not ATTEMPT.exists(), "EXISTING_ATTEMPT_RETAINED")
        print(f"WAVE24_CONDITIONAL_WATCH_ARMED_FOR_CROSS16 pid={os.getpid()}", flush=True)
        deadline = time.monotonic() + 10800
        while not ((CROSS / "SAME_INODE_RELEASE.json").is_file() and PREVIOUS.is_file()):
            wait_path = CROSS / "WAIT.json"
            if wait_path.is_file():
                wait = read(wait_path)
                require(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and
                        wait["native_exit"] == 0, "CROSS16_TERMINAL_FAILED_PRESERVE")
            require(time.monotonic() < deadline, "OBSERVATION_WINDOW_EXPIRED_NO_START")
            time.sleep(10)
        pin = read(HERE / "CANDIDATE_RELEASE.json")
        require(pin["scope"] == SCOPE and pin["sequence"] ==
                ["fiscal162.201912.202001", "cross26.00.2016.segment.176_184", SCOPE], "EXACT_QUEUE_REQUIRED")
        for name in ("managed.py", "preflight.py", "adoption_candidate/adopt.py"):
            path = HERE / name
            require(pin["files"][name]["path"] == str(path) and pin["files"][name]["sha256"] == sha(path),
                    "SEALED_CANDIDATE_CHANGED")
        ready = run(HERE / "preflight.py", "signature-preflight", timeout=250, result=True)
        require(ready["status"] == "WAVE24_UNSIGNED_PREDECESSORS_VERIFIED" and ready["scope"] == SCOPE,
                "NATIVE_PREDECESSOR_NOT_READY")
        run(DRIVER, "stage")
        stage_sha = sha(ATTEMPT / "STAGING.json")
        binding = run(DRIVER, "verify-stage", stage_sha, result=True)["order_binding"]
        require(binding["scope"] == SCOPE, "WRONG_ACTUAL_ORDER_SCOPE")
        start = datetime.now(timezone.utc)
        order = binding | {"issuer_chat": OWNER, "status": "RELEASED_FOR_THIS_SCOPE", "start_at": start.isoformat(),
                           "end_at": (start + timedelta(minutes=8)).isoformat()}
        path = ATTEMPT / "CONTROLLER_ORDER.json"
        with path.open("x") as output:
            json.dump(order, output, ensure_ascii=False, indent=2)
            output.write("\n")
        order_sha = sha(path)
        run(DRIVER, "controller-preflight", stage_sha, order_sha)
        run(DRIVER, "dispatch", stage_sha, order_sha, timeout=7200)
        run(DRIVER, "controller-release")
        run(DRIVER, "final-readback")
        run(ADOPTION, "attempt-001", "gate")
        args = run(ADOPTION, "attempt-001", "review-once", result=True)["post_argv"]
        require(args[:-2] == [sys.executable, "-B", str(ADOPTION), "attempt-001", "post"], "WRONG_POST_COMMAND")
        for name, digest in zip(("ADOPTION_BINDING.json", "INDEPENDENT_REVIEW.json"), args[-2:], strict=True):
            require(sha(ADOPTION.parent / name) == digest, "ACTUAL_ADOPTION_PIN_MISMATCH")
        run(ADOPTION, "attempt-001", "post-once", *args[-2:])
        run(ADOPTION, "attempt-001", "final-readback")
        require(read(ADOPTION.parent / "FINAL_READBACK.json")["status"] == "WAVE24_FISCAL124_READBACK",
                "ACTUAL_FORMAL_READBACK_NOT_FOUND")


if __name__ == "__main__":
    main()

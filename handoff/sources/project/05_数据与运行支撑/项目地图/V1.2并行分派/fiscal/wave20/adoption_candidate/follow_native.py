"""Review untouched real outputs on a private copy and then post the actual fiscal pair."""
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HOME = Path(__file__).resolve().parent
BOARD = HOME.parent / "production_candidate/controller_launch"
ENTRY = HOME / "wave20_adopt.py"
CONTROLLER = "REF_REDACTED"
REVIEW = HOME / "INDEPENDENT_REVIEW.json"
BINDING = HOME / "ADOPTION_BINDING.json"


def recorded_post():
    review = REVIEW.read_bytes()
    binding = BINDING.read_bytes()
    proof = json.loads(review)
    binding_digest = sha256(binding).hexdigest()
    assert proof["binding"] == {"path": str(BINDING), "bytes": len(binding), "sha256": binding_digest}
    assert proof["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE20_EVIDENCE"
    assert proof["scope"] == "fiscal162.201906.201907" and proof["official_added"] == 0
    return [sys.executable, "-B", str(ENTRY), "post", binding_digest, sha256(review).hexdigest()]


def native_review():
    if not REVIEW.is_file():
        command = [sys.executable, "-B", str(ENTRY), "review"]
        result = subprocess.run(command, capture_output=True, text=True, timeout=240, check=False)
        print(result.stdout, end="", flush=True)
        print(result.stderr, end="", file=sys.stderr, flush=True)
        result.check_returncode()
        reviewed = json.loads(result.stdout.strip().splitlines()[-1])
        assert reviewed["post_argv"] == recorded_post()
    return subprocess.run(recorded_post(), check=False).returncode


def follow(predecessor):
    assert os.environ.get("CODEX_THREAD_ID") == CONTROLLER
    with (HOME / "follow_native.lock").open("a") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("FISCAL_WAVE20_ADOPTION_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        print(f"WAITING_FOR_FISCAL_NATIVE_TERMINAL pid={os.getpid()} dispatcher_pid={predecessor}", flush=True)
        end = time.monotonic() + 5400
        while time.monotonic() < end:
            release_path = BOARD / "SAME_INODE_RELEASE.json"
            wait_path = BOARD / "WAIT.json"
            if wait_path.is_file():
                try:
                    status = json.loads(wait_path.read_bytes())["native_exit"]
                    released = json.loads(release_path.read_bytes()) if release_path.is_file() else None
                except json.JSONDecodeError:
                    time.sleep(1)
                    continue
                assert status == 0, f"ACTUAL_FISCAL_NATIVE_EXIT_{status}"
                if released is not None:
                    assert released["acquired"] and released["closed"]
                    return native_review()
            try:
                os.kill(predecessor, 0)
            except ProcessLookupError:
                if not release_path.is_file():
                    raise RuntimeError("FISCAL_DISPATCHER_GONE_WITHOUT_RELEASE_RECEIPT")
            time.sleep(5)
    raise TimeoutError("FISCAL_RELEASE_WAIT_EXPIRED")


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

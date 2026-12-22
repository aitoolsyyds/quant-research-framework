"""Send the real five-batch completion to the original 64-bucket acceptance entry."""
from argparse import ArgumentParser
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
ROOT = HERE.parent
ENTRY = HERE / "adopt.py"
AGGREGATE = ROOT / "moderator_follow_batches/FOLLOW_BATCHES_TERMINAL.json"
PARENT = 77909
FINAL_STATUS = "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
COORDINATOR = "REF_REDACTED"


def now():
    return datetime.now(timezone.utc).isoformat()


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def doc(path, expected=None):
    require(expected is None or pin(path) == expected, "PRICE77_REAL_TERMINAL_REF_CHANGED")
    return json.loads(path.read_bytes())


def save(path, result):
    with path.open("x", encoding="utf-8") as out:
        json.dump(result, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())


def parent_identity():
    proc = subprocess.run(["/bin/ps", "-p", str(PARENT), "-o", "lstart=", "-o", "stat=", "-o", "command="],
                          text=True, capture_output=True, check=False, timeout=5)
    parts = proc.stdout.strip().split(maxsplit=6)
    return (" ".join(parts[:5]) if proc.returncode == 0 and len(parts) == 7 and not parts[5].startswith("Z")
            and str(ROOT / "follow_batches.py") in parts[6] else None)


def verify_terminal(aggregate):
    groups = ("batch-01", "batch-02", "batch-03", "batch-04", "batch-05")
    require(aggregate["status"] == "ALL_FIVE_ORIGINAL_PRICE77_BATCHES_A_B_AND_RELEASES_VERIFIED"
            and aggregate["formal_written"] is False and tuple(r["batch"] for r in aggregate["batches"]) == groups
            and [aggregate[name] for name in ("keys", "natives", "prepared_body_reads", "fixed_numeric_or_state_checks")]
            == [33170, 310, 99, 620], "PRICE77_REAL_FIVE_BATCH_TOTALS_REQUIRED")
    parent = ROOT / "attempts/batch-05/controller_launch"
    last = aggregate["batches"][-1]
    terminal = doc(parent / "WAIT.json", last["actual_parent_wait"])
    released = doc(parent / "SAME_INODE_RELEASE.json", last["same_inode_release"])
    require(aggregate["same_inode_release"] == last["same_inode_release"]
            and terminal["source"] == "ACTUAL_PARENT_WAIT" and terminal["native_exit"] == 0
            and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and released["closed"] is released["acquired"] is True
            and [row["bucket"] for row in last["buckets"]] == [37]
            and last["buckets"][0]["keys"] == 3531, "PRICE77_ACTUAL_FINAL_BUCKET_OR_RELEASE_MISMATCH")


def invoke(out, action, *args):
    argv = [sys.executable, "-B", str(ENTRY), action, *args]
    completed = subprocess.run(argv, cwd=PROJECT, capture_output=True, text=True, timeout=180, check=False)
    receipt = {"argv": argv, "exit": completed.returncode, "stdout": completed.stdout, "stderr": completed.stderr, "at": now()}
    save(out / f"{action}.json", receipt)
    try:
        answer = json.loads(completed.stdout)
    except ValueError:
        answer = {"reason": "ORIGINAL_ACCEPTANCE_STDOUT_NOT_JSON"}
    require(completed.returncode == 0, f"PRICE77_ORIGINAL_{action.upper()}_REFUSED:{answer.get('reason', '')}")
    return answer


def follow(out, seconds):
    require(os.environ.get("CODEX_THREAD_ID") == COORDINATOR, "PRICE77_ORIGINAL_COORDINATOR_ONLY")
    original_identity = parent_identity()
    require(original_identity is not None or AGGREGATE.is_file(), "PRICE77_PRODUCER_FOLLOWER_HANDLE_MISSING")
    save(out / "START.json", {"at": now(), "pid": os.getpid(), "producer_follower": PARENT, "identity": original_identity,
                            "original_entry": pin(ENTRY), "bounded_wait_seconds": seconds})
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        live = original_identity is not None and parent_identity() == original_identity
        if AGGREGATE.is_file():
            try:
                aggregate = doc(AGGREGATE)
            except json.JSONDecodeError:
                require(live, "PRICE77_TERMINAL_RECEIPT_INCOMPLETE_AND_HANDLE_CLOSED")
            else:
                verify_terminal(aggregate)
                break
        if not live:
            save(out / "RESULT.json", {"status": "ACTUAL_FOLLOWER_EXITED_WITHOUT_AGGREGATE", "at": now()})
            return 2
        time.sleep(10)
    else:
        save(out / "RESULT.json", {"status": "WAIT_WINDOW_ENDED", "at": now(),
                                   "producer_follower_observed_alive": parent_identity() == original_identity})
        return 75

    # Each command is the existing coordinator-owned three-book acceptance contract.
    preflight = invoke(out, "preflight")
    require(preflight["status"] in {"PRICE77_NINE_ACTUAL_TERMINALS_READY_FOR_FORMAL_PLAN",
                                    "PRICE77_NINE_ORIGINAL_TERMINALS_AND_PLAN_READBACK"}, "PRICE77_ORIGINAL_PROOF_NOT_READY")
    plan = invoke(out, "plan")
    require(Path(plan["path"]) == HERE / "PLAN.json" and pin(HERE / "PLAN.json") == plan, "PRICE77_FORMAL_PLAN_HASH")
    accepted = invoke(out, "post-once", plan["sha256"])
    rechecked = invoke(out, "final-readback")
    require(accepted == rechecked and rechecked["status"] == FINAL_STATUS and rechecked["formal_written"]
            and (rechecked["accepted_buckets"], rechecked["accepted_keys"], rechecked["added_keys"]) == (64, 277130, 33170),
            "PRICE77_NATIVE_FORMAL_READBACK_INCOMPLETE")
    save(out / "RESULT.json", {"status": FINAL_STATUS, "at": now(), "aggregate": pin(AGGREGATE),
                              "formal_readback": pin(HERE / "FINAL_READBACK.json"), "readback": rechecked})
    return 0


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=3600)
    options = parser.parse_args()
    out = options.output
    require(out.resolve() == out and out.parent == HERE and out.name.startswith("follow-")
            and 0 < options.seconds <= 7200, "EXACT_OWNED_FOLLOW_OUTPUT_AND_BOUND_REQUIRED")
    out.mkdir(mode=0o700)
    try:
        raise SystemExit(follow(out, options.seconds))
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        save(out / "FAILURE.json", {"status": "PROOF_OR_ACCEPTANCE_FAILURE_PRESERVED", "at": now(), "reason": str(error)})
        raise SystemExit(2) from error

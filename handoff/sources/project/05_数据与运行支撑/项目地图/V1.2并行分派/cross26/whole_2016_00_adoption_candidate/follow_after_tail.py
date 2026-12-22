"""Supervise the original full Cross26 collection and independent review after the four tails."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import managed_collect as M


A, C = M.A, M.C
need = C.need
HERE = Path(__file__).resolve().parent
BOARD = HERE / "moderator_follow"
ATTEMPT = HERE / "collect-001"
ORDER = HERE / "ROOT_COLLECT_ORDER_collect-001.json"
HANDOFF = (C.LANES / "cross26/remaining_2016_00_four_segments_candidate/managed_tail_candidate"
           / "next_collect_handoff.py")
RELEASE = HERE / "CANDIDATE_RELEASE.json"
RELEASE_SHA = "6523e17744b607f7e0bdb4731e974425ab40918e909312d830f08bd55bc088a1"


class Pending(RuntimeError):
    pass


def invoke(entry, *args, timeout=900):
    cmd = [str(C.NATIVE), "-B", str(entry), *args]
    result = subprocess.run(cmd, cwd=C.PROJECT, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode not in (0, 75):
        raise ValueError(f"ORIGINAL_COMMAND_REFUSED:{entry.name}:{result.returncode}:{result.stderr[-1600:]}")
    return result.returncode, json.loads(result.stdout)


def preview():
    release = C.read(C.pin(RELEASE, RELEASE_SHA), RELEASE)
    need(all(C.pin(path) in release["pins"] for path in (HERE / "managed_collect.py", HERE / "custody.py", HERE / "adopt.py")),
         "CROSS26_SEALED_COLLECTION_OR_REVIEW_CODE_DRIFT")
    code, result = invoke(HANDOFF, "attempt-001", timeout=120)
    if code == 75:
        need(result["reason"] == "WAIT_FOR_ACTUAL_TAIL_RELEASE", "CROSS26_UNEXPECTED_PREDECESSOR_PENDING")
        raise Pending(result["reason"])
    need(result["status"] == "READ_ONLY_COLLECTOR_HANDOFF_READY" and result["scope"] == C.SCOPE
         and result["collector_destination"] == str(HERE / "TAIL_COMPLETIONS.json")
         and result["collect_plan_entry"] == str(HERE / "custody.py"), "CROSS26_EXACT_TAIL_HANDOFF_REQUIRED")
    tail_path = Path(result["tail_same_inode_release"]["path"])
    tail = C.read(result["tail_same_inode_release"], tail_path)
    native = C.read(result["tail_parent_wait"])
    need(tail["parent_wait"] == result["tail_parent_wait"] and tail["acquired"] is tail["closed"] is True
         and native["source"] == "ACTUAL_PARENT_WAIT" and type(native["native_exit"]) is int
         and native["native_exit"] == 0, "CROSS26_ORIGINAL_TAIL_TERMINAL_REQUIRED")
    return result


def owner_is_idle(handoff):
    result = subprocess.run(["/usr/sbin/lsof", "-nP", "-Fp", str(C.LOCK)], capture_output=True, text=True,
                            timeout=5, check=False)
    if result.returncode == 0 and any(line.startswith("p") for line in result.stdout.splitlines()):
        raise Pending("WAIT_FOR_RELEASED_CROSS26_LOCK_TO_BE_IDLE")
    need(result.returncode == 1 and not result.stdout and not result.stderr, "CROSS26_LIVE_LOCK_OBSERVATION_FAILED")
    tail = C.read(handoff["tail_same_inode_release"])
    identity = C.LOCK.lstat()
    need((identity.st_dev, identity.st_ino) == (tail["device"], tail["inode"]),
         "CROSS26_TAIL_RELEASE_INODE_CHANGED")


def issue(handoff):
    owner_is_idle(handoff)
    saved = HERE / "TAIL_COMPLETIONS.json"
    if saved.is_file():
        need(C.read(C.pin(saved), saved) == handoff["collector_copy_payload"], "CROSS26_TAIL_HANDOFF_CHANGED_PRESERVE")
        tail = C.pin(saved)
    else:
        tail = A.save(saved, handoff["collector_copy_payload"])
    price_formal = C.pin(C.PRICE_FORMAL)
    price = C.read(C.pin(C.PRICE_FORMAL.with_name("INTENT.json")))["proof"]
    order = {"status": "COORDINATOR_APPROVED_CROSS26_2016_00_ORIGINAL_FULL_COLLECT", "issuer_chat": C.COORDINATOR,
             "scope": C.SCOPE, "attempt": ATTEMPT.name, "at": A.L.now(), "controller": C.pin(HERE / "managed_collect.py"),
             "tail_completions": tail, "wave24_formal": C.pin(M.W24), "wave33_formal": C.pin(M.W33),
             "price77_05_06": C.pin(M.OLD_PRICE), "last_price77_release": price["fresh_release"],
             "price77_formal": price_formal}
    tail_release = C.read(handoff["tail_same_inode_release"])
    C.price_formal(order, {key: tail_release[key] for key in ("path", "device", "inode")})
    return A.save(ORDER, order)


def collect_and_review(order, *, start, attempt=ATTEMPT):
    digest = order["sha256"]
    entry = HERE / "managed_collect.py"
    if start:
        code, wait = invoke(entry, "dispatch", attempt.name, digest, timeout=7500)
        need(code == 0 and wait["native_exit"] == 0, "CROSS26_ORIGINAL_COLLECT_NOT_SUCCESSFUL_PRESERVE")
    elif not (attempt / "PARENT_WAIT.json").is_file():
        raise Pending("WAIT_FOR_ORIGINAL_MANAGED_COLLECTION_PARENT_RECEIPT")
    code, run = invoke(entry, "read-and-close", attempt.name, digest)
    need(code == 0, "CROSS26_ORIGINAL_RELEASE_NOT_SUCCESSFUL")
    review = HERE / "review-001"
    if not review.exists():
        code, _ = invoke(HERE / "adopt.py", "review", run["sha256"], timeout=600)
        need(code == 0, "CROSS26_ORIGINAL_INDEPENDENT_REVIEW_NOT_SUCCESSFUL_PRESERVE")
    elif not (review / "WAIT.json").is_file():
        raise Pending("WAIT_FOR_ORIGINAL_INDEPENDENT_REVIEW_RECEIPT")
    wait_ref, wait = A.actual_wait(review, A.review_argv(run), run)
    result = C.read(wait["stdout"], review / "stdout")
    need(wait["native_exit"] == 0 and result["status"] == "PASS_2016_00_ORIGINAL_16_AB_AND_FULL_CHECK"
         and result["scope"] == C.SCOPE and result["keys"] == C.KEYS and result["prespecified_state_samples"] == C.SAMPLES
         and result["run"] == run, "CROSS26_ORIGINAL_FULL_REVIEW_DRIFT")
    return {"status": "CROSS26_2016_00_ORIGINAL_COLLECTION_AND_INDEPENDENT_REVIEW_READY",
            "collect_run": run, "independent_review_wait": wait_ref, "independent_review": wait["stdout"],
            "scope": C.SCOPE, "keys": C.KEYS, "fixed_state_samples": C.SAMPLES, "formal_write": False}


def follow(wait_seconds):
    A.coordinator()
    BOARD.mkdir(exist_ok=True)
    with (BOARD / "watch.lock").open("a+b") as watcher:
        fcntl.flock(watcher.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        deadline = time.monotonic() + wait_seconds
        final = BOARD / "REVIEW_READY.json"
        observed = None
        while True:
            try:
                if ORDER.is_file():
                    order = C.pin(ORDER)
                    if not ATTEMPT.exists():
                        owner_is_idle(preview())
                    result = collect_and_review(order, start=not ATTEMPT.exists())
                else:
                    need(not ATTEMPT.exists(), "CROSS26_EXISTING_ATTEMPT_WITHOUT_ORDER_PRESERVED")
                    result = collect_and_review(issue(preview()), start=True)
                if not final.is_file():
                    A.save(final, result)
                need(C.read(C.pin(final)) == result, "CROSS26_COLLECTOR_FINAL_REVIEW_READBACK_CHANGED")
                return C.pin(final)
            except Pending as error:
                if observed is None:
                    pending = BOARD / f"WAITING_{os.getpid()}.json"
                    A.save(pending, {"reason": str(error), "pid": os.getpid(), "at": A.L.now()})
                    observed = pending
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(10, remaining))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("preview", "follow"))
    cli.add_argument("--wait-seconds", type=int, default=0)
    args = cli.parse_args()
    need(args.wait_seconds >= 0, "CROSS26_NONNEGATIVE_WAIT_REQUIRED")
    try:
        reply = preview() if args.mode == "preview" else follow(args.wait_seconds)
    except Pending as error:
        print(json.dumps({"status": "PENDING", "reason": str(error)}))
        raise SystemExit(75)
    print(json.dumps(reply, ensure_ascii=False, indent=2))

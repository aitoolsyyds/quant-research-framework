"""Run the sealed Wave26 stages after the actual Wave25 and PRICE77 predecessors."""

import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import managed as native


P = native.P
HERE = Path(__file__).resolve().parent
BOARD = HERE / "moderator_follow"
ADOPT = HERE / "adoption_candidate/adopt.py"
FINAL = ADOPT.parent / "FINAL_READBACK.json"
ANCHORS = {
    HERE / "MANAGED_CANDIDATE_RELEASE.json": "110b03807f0e840bde99bf08bb4570986746debf9cc805d87aa03fd3226a284b",
    ADOPT.parent / "ADOPTION_CANDIDATE_RELEASE.json": "d35c91ff674ba9a909277d26ee23e117e8bb823e41788b263d40faf7506885aa",
}
PREDECESSOR_FILES = (
    (native.custody.W25_ADOPT / "FINAL_READBACK.json", "WAIT_WAVE25_ACTUAL_AB_FORMAL126_AND_SAME_INODE_RELEASE"),
    (native.custody.PRICE_DIR / "FINAL_READBACK.json", "WAIT_PRICE77_ACTUAL_FORMAL64_AND_SAME_INODE_RELEASE"),
)


def sealed():
    for path, sha in ANCHORS.items():
        native.need(P.pin(path)["sha256"] == sha, "WAVE26_CANDIDATE_RELEASE_CHANGED:" + path.name)
        release = P.read(path)
        for ref in [release["entry"], *release["sources"], *release.get("dependencies", [])]:
            native.need(P.pin(Path(ref["path"])) == ref, "WAVE26_EXACT_SEALED_SOURCE_CHANGED")


def save(path, value):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    native.need(P.read(path) == value, "WAVE26_FOLLOWER_WRITTEN_RECEIPT_CHANGED")


def execute(entry, *args):
    command = [sys.executable, "-B", str(entry), *args]
    result = subprocess.run(command, cwd=P.ROOT, capture_output=True, text=True, check=False)
    return {"argv": command, "exit": result.returncode, "stdout": result.stdout, "stderr": result.stderr,
            "at": datetime.now(timezone.utc).isoformat()}


def step(name, entry, *args):
    receipt = BOARD / f"{name}.json"
    if receipt.is_file():
        result = P.read(receipt)
        native.need(result["argv"] == [sys.executable, "-B", str(entry), *args],
                    "WAVE26_EXISTING_STEP_HAS_DIFFERENT_INPUTS:" + name)
    else:
        result = execute(entry, *args)
        save(receipt, result)
    native.need(result["exit"] == 0,
                f"WAVE26_ACTUAL_STEP_FAILED_PRESERVED:{name}:{result['exit']}:{result['stderr'][-1200:]}")
    return json.loads(result["stdout"])


def claim():
    old = BOARD / "CLAIM.json"
    if old.is_file():
        return P.read(old)
    native.need(not native.ORDER.exists(), "WAVE26_EXISTING_UNCLAIMED_ORDER_PRESERVED")
    stage = step("STAGE", native.CODE, "stage")
    spec = step("VERIFY_STAGE", native.CODE, "verify-stage", stage["sha256"])
    binding = spec["order_binding"]
    native.need(binding["staging"] == stage and spec["max_minutes"] == 10,
                "WAVE26_STAGE_OR_ORIGINAL_SLOT_WINDOW_DIFFERS")
    at = datetime.now(timezone.utc)
    order = binding | {"issuer_chat": native.custody.OWNER, "status": "RELEASED_FOR_THIS_SCOPE",
                       "start_at": at.isoformat(), "end_at": (at + timedelta(minutes=10)).isoformat()}
    save(native.ORDER, order)
    result = {"stage": stage, "order": P.pin(native.ORDER)}
    save(old, result)
    return result


def complete(plan):
    stage, order = plan["stage"], plan["order"]
    native.need(P.pin(native.STAGING) == stage and P.pin(native.ORDER) == order,
                "WAVE26_CLAIMED_STAGE_OR_ORDER_CHANGED")
    step("SIGNED_PREFLIGHT", native.CODE, "controller-preflight", stage["sha256"], order["sha256"])
    step("DISPATCH", native.CODE, "dispatch", stage["sha256"], order["sha256"])
    release = step("RELEASE", native.CODE, "controller-release")
    readback = step("NATIVE_TERMINAL", native.CODE, "final-readback")
    gate = step("ADOPTION_GATE", ADOPT, native.HOME.name, "gate")
    native.need(gate["native"]["release"] == release and gate["native"]["native_readback"] == readback,
                "WAVE26_FORMAL_GATE_NATIVE_CHAIN_CHANGED")
    review = step("ORIGINAL_INDEPENDENT_REVIEW", ADOPT, native.HOME.name, "review-once")
    binding, independent = [P.pin(ADOPT.parent / name)["sha256"] for name in
                            ("ADOPTION_BINDING.json", "INDEPENDENT_REVIEW.json")]
    native.need(review["post_argv"][-2:] == [binding, independent], "WAVE26_REVIEW_FORMAL_INPUTS_CHANGED")
    posted = step("FORMAL_POST", ADOPT, native.HOME.name, "post-once", binding, independent)
    verified = step("FORMAL_READBACK", ADOPT, native.HOME.name, "final-readback")
    native.need(posted == verified == P.read(FINAL) and posted["status"] == "WAVE26_FISCAL128_READBACK"
                and posted["scope"] == native.SCOPE, "WAVE26_ORIGINAL_FORMAL_RESULT_CHANGED")
    return {"status": posted["status"], "formal_readback": P.pin(FINAL)}


def follow(wait_seconds):
    native.need(os.environ.get("CODEX_THREAD_ID") == native.custody.OWNER and __debug__,
                "WAVE26_ONLY_ORIGINAL_COORDINATOR")
    sealed()
    BOARD.mkdir(exist_ok=True)
    end = time.monotonic() + wait_seconds
    with (BOARD / "watch.lock").open("a+b") as guard:
        fcntl.flock(guard.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        old = BOARD / "FINAL_READBACK.json"
        if old.is_file():
            result = P.read(old)
            native.need(result["formal_readback"] == P.pin(FINAL), "WAVE26_EXISTING_FINAL_RESULT_CHANGED")
            return result, 0
        if not (BOARD / "CLAIM.json").is_file():
            while True:
                missing = next((reason for path, reason in PREDECESSOR_FILES if not path.is_file()), None)
                if wait_seconds and missing:
                    value = {"status": "WAVE26_PENDING", "reason": missing, "scope": native.SCOPE,
                             "production_started": False, "formal_written": False}
                else:
                    probe = execute(native.CODE, "candidate-preview")
                    value = json.loads(probe["stdout"])
                    if probe["exit"] == 0:
                        native.need(value["status"] == "WAVE26_READ_ONLY_PREDECESSORS_VERIFIED",
                                    "WAVE26_EXACT_PREDECESSOR_GATE_REQUIRED")
                        break
                    native.need(probe["exit"] == 75 and value["status"] == "WAVE26_PENDING", "WAVE26_REFUSED:" + str(value))
                waiting = BOARD / f"WAITING_{os.getpid()}.json"
                if not waiting.is_file():
                    save(waiting, value | {"observer_pid": os.getpid()})
                if (remaining := end - time.monotonic()) <= 0:
                    return value, 75
                time.sleep(min(10, remaining))
        sealed()
        result = complete(claim())
        save(old, result)
        return result, 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    native.need(args.wait_seconds >= 0, "WAVE26_NONNEGATIVE_WAIT_REQUIRED")
    outcome, code = follow(args.wait_seconds)
    print(json.dumps(outcome, ensure_ascii=False))
    raise SystemExit(code)

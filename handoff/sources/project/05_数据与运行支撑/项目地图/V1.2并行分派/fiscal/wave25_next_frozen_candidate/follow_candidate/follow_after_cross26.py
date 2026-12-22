"""Coordinator-only follow of sealed Wave25 original native and fiscal adoption entrypoints."""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(WAVE))
import managed as native

P = native.P
ADOPT = WAVE / "adoption_candidate/adopt.py"
HOME = native.HOME
ORDER, STAGE = native.ORDER, native.STAGING
FOLLOW = HERE / "moderator_follow"
RELEASE = WAVE / "CANDIDATE_RELEASE.json"
RELEASE_SHA = "af3fe720232af27b8e1d2089a0e99b40dfbec978a2c9c62e1ee004afb7f71302"
ADOPTION_RELEASE = ADOPT.parent / "ADOPTION_CANDIDATE_RELEASE.json"
ADOPTION_SHA = "aad3f5fb40f98d5f6929c4205bc63f5799a1709ad08ac0b0a9e84f1aa844d76b"
ROOT = "REF_REDACTED"


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path, body):
    wire = (json.dumps(body, ensure_ascii=False, indent=2) + "\n").encode()
    with path.open("xb") as file:
        file.write(wire)
        file.flush()
        os.fsync(file.fileno())
    return P.pin(path)


def run(script, *args):
    cmd = [sys.executable, "-B", str(script), *args]
    proc = subprocess.run(cmd, cwd=P.ROOT, capture_output=True, text=True, check=False)
    lines = [row for row in (proc.stdout.strip(), proc.stderr.strip()) if row]
    body = None
    for line in lines:
        try:
            body = json.loads(line)
            break
        except json.JSONDecodeError:
            pass
    return {"argv": cmd, "actual_exit": proc.returncode, "result": body, "stdout": proc.stdout,
            "stderr": proc.stderr, "at": now()}


def original_pins():
    native.need(P.pin(RELEASE)["sha256"] == RELEASE_SHA, "SEALED_WAVE25_ORIGINAL_NATIVE_RELEASE_CHANGED")
    accepted = P.read(RELEASE)
    native.need(P.pin(native.CODE) in accepted["pins"], "WAVE25_ORIGINAL_NATIVE_ENTRY_CHANGED")
    native.need(P.pin(ADOPTION_RELEASE)["sha256"] == ADOPTION_SHA
         and P.pin(ADOPT) in P.read(ADOPTION_RELEASE)["pins"], "WAVE25_ORIGINAL_ADOPTION_ENTRY_CHANGED")
    return P.pin(RELEASE), P.pin(ADOPTION_RELEASE)


def preview():
    original_pins()
    result = run(native.CODE, "candidate-preview")
    data = result["result"]
    native.need(isinstance(data, dict)
         and (result["actual_exit"], data["status"]) in (
         (75, "WAVE25_PENDING"), (0, "WAVE25_READ_ONLY_PREDECESSOR_FOUND")),
         "ORIGINAL_WAVE25_PREVIEW_REFUSED:" + result["stderr"])
    return result


def invoke(name, script, *args):
    attempt = FOLLOW / f"{name}.json"
    wanted = [sys.executable, "-B", str(script), *args]
    if attempt.exists():
        record = P.read(attempt)
        native.need(record["argv"] == wanted, "DIFFERENT_EXISTING_FOLLOWER_STEP_PRESERVED:" + name)
    else:
        record = run(script, *args)
        save(attempt, record)
    native.need(record["actual_exit"] == 0, "ORIGINAL_STEP_FAILED_PRESERVED:" + name + ":" + record["stderr"][-1500:])
    return record["result"]


def complete(claim):
    stage_ref, order_ref = claim["stage"], claim["order"]
    native.need(P.pin(STAGE) == stage_ref and P.pin(ORDER) == order_ref, "ORIGINAL_WAVE25_EXISTING_STAGE_OR_ORDER_CHANGED")
    invoke("DISPATCH", native.CODE, "dispatch", stage_ref["sha256"], order_ref["sha256"])
    release = invoke("RELEASE", native.CODE, "controller-release")
    terminal = invoke("TERMINAL", native.CODE, "final-readback")
    custody = invoke("ADOPTION_GATE", ADOPT, HOME.name, "gate")
    native.need(custody["native"]["release"] == release and custody["native"]["native_readback"] == terminal,
                "REAL_PARENT_A_B_AND_SAME_INODE_GATE_MISMATCH")
    review = invoke("ACTUAL_REVIEW", ADOPT, HOME.name, "review-once")
    binding, independent = (P.pin(ADOPT.parent / name)["sha256"] for name in
                            ("ADOPTION_BINDING.json", "INDEPENDENT_REVIEW.json"))
    native.need(review["post_argv"][-2:] == [binding, independent], "ORIGINAL_REVIEW_POST_ARGUMENT_MISMATCH")
    receipt = invoke("FORMAL_POST", ADOPT, HOME.name, "post-once", binding, independent)
    native.need(receipt["status"] == "WAVE25_FISCAL126_READBACK" and receipt["scope"] == native.SCOPE,
                "ORIGINAL_FORMAL_READBACK_MISSING")
    return {"status": "PASS_WAVE25_NATIVE_AND_FORMAL_FOLLOW", "scope": native.SCOPE,
            "native_terminal": terminal, "same_inode_release": release,
            "formal_receipt": P.pin(ADOPT.parent / "FINAL_READBACK.json")}


def follow(wait_seconds):
    native.coordinator(ROOT)
    native.need(wait_seconds >= 0, "NONNEGATIVE_WAVE25_WAIT")
    original_pins()
    FOLLOW.mkdir(exist_ok=True)
    with (FOLLOW / "watch.lock").open("a+b") as watcher:
        fcntl.flock(watcher.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        claim_path, terminal = FOLLOW / "CLAIM.json", FOLLOW / "FINAL_READBACK.json"
        if terminal.is_file():
            result = P.read(terminal)
            native.need(result["formal_receipt"] == P.pin(ADOPT.parent / "FINAL_READBACK.json"),
                        "EXISTING_FORMAL_READBACK_CHANGED")
            return result, 0
        if claim_path.is_file():
            result = complete(P.read(claim_path))
        else:
            if ORDER.exists() or ORDER.is_symlink() or HOME.exists():
                return {"status": "PREEXISTING_WAVE25_STAGE_ORDER_OR_OWNER_PRESERVED"}, 75
            expires = time.monotonic() + wait_seconds
            while True:
                gate = preview()
                if gate["actual_exit"] == 0:
                    break
                waiting = FOLLOW / "WAITING.json"
                if not waiting.exists():
                    save(waiting, gate)
                if (remaining := expires - time.monotonic()) <= 0:
                    return gate["result"], 75
                time.sleep(min(5, remaining))
            native.need(not ORDER.exists() and not HOME.exists(), "PREEXISTING_WAVE25_STAGE_ORDER_OR_OWNER_PRESERVED")
            preflight = save(FOLLOW / "READY_PREFLIGHT.json", gate)
            stage_ref = invoke("STAGE", native.CODE, "stage")
            order = invoke("VERIFY_STAGE", native.CODE, "verify-stage", stage_ref["sha256"])
            now_utc = datetime.now(timezone.utc)
            native.need(order["max_minutes"] == 10 and order["order_binding"]["staging"] == stage_ref
                         and order["order_binding"]["predecessors"]["last_final_readback"] ==
                             gate["result"]["predecessor"]["last_final_readback"], "ACTUAL_SIGNING_SCOPE_CHANGED")
            order_ref = save(ORDER, order["order_binding"] | {"issuer_chat": ROOT, "status": "RELEASED_FOR_THIS_SCOPE",
                           "start_at": now_utc.isoformat(), "end_at": (now_utc + timedelta(minutes=10)).isoformat()})
            pre = invoke("SIGNED_PREFLIGHT", native.CODE, "controller-preflight", stage_ref["sha256"], order_ref["sha256"])
            native.need(pre["lock_attempted"] is False, "EXPECTED_SIGNED_READONLY_CHECK")
            claim = {"preflight": preflight, "stage": stage_ref, "order": order_ref, "at": now()}
            save(claim_path, claim)
            result = complete(claim)
        save(terminal, result)
        return result, 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("preview")
    runner = modes.add_parser("follow")
    runner.add_argument("--wait-seconds", required=True, type=int)
    args = parser.parse_args()
    if args.mode == "preview":
        pending = preview()
        data, code = pending["result"], pending["actual_exit"]
    else:
        data, code = follow(args.wait_seconds)
    print(json.dumps(data, ensure_ascii=False, indent=2))
    raise SystemExit(code)

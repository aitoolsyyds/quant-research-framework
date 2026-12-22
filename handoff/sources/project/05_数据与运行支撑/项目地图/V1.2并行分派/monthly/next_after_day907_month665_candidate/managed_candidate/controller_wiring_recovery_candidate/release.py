"""Read both actual A/B and parent waits and close only the exact original inode."""
import argparse
import ast
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from contract import CLAIM, DAY, DAY_OWNER, HERE, ISSUER, MONTH, MONTHLY, MONTH_OWNER, PAIR, PY, REAL_LOCK, need, pin, read, read_pin
from fiscal_gate import Pending, fiscal_gate, timestamp, zero
from prepare_pair import publish

CONTROL_SOURCE = MONTHLY / "wave30/accept_pair.py"
WAIT_SOURCE = MONTHLY / "wave32_candidate/moderator_follow_candidate/follow.py"
SOURCES = {"physical_waits": (CONTROL_SOURCE, "6e5cd5e22da539cee98a6fbb851bfedc89047d71dd9849d0feaf5d54e64eb2f2"),
           "exclusive_release": (WAIT_SOURCE, "680e9a670bf21a020e7f440f92e0c3c973f523db3bd7db4d0a398475aee78dae")}
EXPECTED = {"daily": (DAY, DAY_OWNER / "state", 59868, 72), "month": (MONTH, MONTH_OWNER / "native_state", 26169, 1464)}


def now():
    return datetime.now(timezone.utc)


def exact(ref, path):
    need(Path(ref["path"]) == path, "ORIGINAL_RECEIPT_EXACT_PATH_REQUIRED:" + path.name)
    return read_pin(ref)


def inherit(label, function, scope):
    path, digest = SOURCES[label]
    raw = path.read_bytes()
    need(sha256(raw).hexdigest() == digest, "ORIGINAL_RELEASE_VERIFIER_SOURCE_DRIFT")
    fn, = [node for node in ast.parse(raw).body if isinstance(node, ast.FunctionDef) and node.name == function]
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(path), "exec"), scope)
    return scope[function]


native_waits = inherit("physical_waits", "native_waits", globals() | {"checked": read_pin, "LOCK": REAL_LOCK})
release_once = inherit("exclusive_release", "release_once", globals())


def phase_refs(pair, branches=EXPECTED):
    phases = {}
    for role, (scope, state, keys, samples) in branches.items():
        info = pair["business"][role]
        receipt_path = state / "attempts" / scope / "check-001/receipt.json"
        report = exact(info["receipt"], receipt_path)
        expected_counts = {"structure": {"mode": "full", "expected": keys, "checked": keys, "differences": 0},
                           "numeric": {"mode": "prespecified_sample", "expected": samples, "checked": samples, "differences": 0}}
        need(report["task_id"] == scope and report["status"] == "passed" and report["complete"] is True
             and report["observed"]["counts"] == info["coverage"] == expected_counts,
             "WRONG_EXACT_ORIGINAL_NATIVE_A_B_REPORT:" + scope)
        phases[role] = {"receipt": info["receipt"], "exits": {}}
        for phase, ref in zip(("compute", "check"), info["exits"], strict=True):
            halted = exact(ref, state / "attempts" / scope / f"{phase}-001/exit.json")
            need(halted["phase"] == phase and zero(halted["native_exit"]) and zero(halted["supervisor_exit"])
                 and halted["reason"] is None and not halted["reconciled_orphan"],
                 "ORIGINAL_NATIVE_PHASE_FAILED_PRESERVE:" + scope + ":" + phase)
            phases[role]["exits"][phase] = ref
    return phases


def actual(job):
    need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", job.name) is not None
         and job.name == "day05-month29-after-cross064-072-retry002"
         and job.parent == HERE / "controller_runs" and job.resolve() == job, "EXACT_OWNED_CONTROLLER_JOB")
    path = job / "WAIT.json"
    if not path.is_file():
        raise Pending("WAITING_FOR_REAL_PAIR_PARENT")
    wait = read(path)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int, "ACTUAL_PARENT_WAIT_REQUIRED")
    need(zero(wait["native_exit"]), f"ACTUAL_PAIR_PARENT_FAILED_PRESERVE:{wait['native_exit']}:{path}")
    result, wait_ref, result_ref, lease = native_waits(job, {"daily": DAY, "month": MONTH})
    launch = exact(wait["launch"], job / "LAUNCH.json")
    claim = read_pin(pin(CLAIM))
    slot = exact(claim["slot"], job / "JOINT_SLOT.json")
    req = exact(claim["request"], job / "REQUEST.json")
    need(wait_ref == pin(path) and claim["pair"] == slot["pair"] == req["pair"] == PAIR
         and launch["argv"][:8] == [str(PY), "-I", "-B", "-u", str(HERE / "controller.py"), "parent", "--job", job.name]
         and wait["pid"] == launch["pid"] == slot["controller_pid"] == req["pid"]
         and slot["request"] == claim["request"] and claim["actual_acquisition"] == result["acquisition"]
         and slot["issuer_chat"] == ISSUER and slot["controller_identity"] == req["identity"]
         and slot["wave30_handoff"] == claim["fiscal"]["wave30_handoff"]
         == fiscal_gate(slot["shared_lock"], slot["fiscal_formal"], sealed=True),
         "ACTUAL_ORIGINAL_PAIR_CLAIM_OR_PREDECESSOR_DRIFT")
    need(wait["stdout"] == pin(job / "parent.stdout") and wait["stderr"] == pin(job / "parent.stderr"),
         "ORIGINAL_PARENT_LOGS_CHANGED")
    return wait_ref, result_ref, lease, phase_refs(result)


def terminal(job, allow_release=False):
    parent, result, lease, phases = actual(job)
    path = job / "SAME_INODE_RELEASE.json"
    if not path.is_file() and not allow_release:
        raise Pending("WAITING_FOR_ORIGINAL_SAME_INODE_RELEASE")
    need(path.is_file() or os.environ.get("CODEX_THREAD_ID") == ISSUER,
         "MAIN_CONTROLLER_CHAT_ONLY_FOR_SHARED_RELEASE")
    release = release_once(job, parent, result, lease)
    answer = {"status": "ACTUAL_PAIR_DAY05_MONTH29_RELEASED", "pair": PAIR,
              "actual_parent_wait": parent, "original_result": result,
              "original_A_B_phases": phases, "same_inode_release": release, "formal_write": False}
    combined = job / "NATIVE_TERMINAL_READBACK.json"
    if allow_release and not combined.is_file():
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "MAIN_CONTROLLER_CHAT_ONLY_TO_SEAL_NATIVE_TERMINAL")
        publish(combined, answer)
    if combined.is_file():
        ref = pin(combined)
        need(read_pin(ref) == answer, "PRESERVE_EXISTING_DIFFERENT_NATIVE_TERMINAL_READBACK")
        answer = answer | {"terminal_receipt": ref}
    return answer


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("release", "terminal-readback"))
    parser.add_argument("--job", required=True)
    args = parser.parse_args()
    try:
        answer, code = terminal(HERE / "controller_runs" / args.job, args.action == "release"), 0
    except Pending as error:
        answer, code = {"status": "PENDING", "reason": str(error)}, 75
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        answer, code = {"status": "PRESERVE", "reason": str(error)}, 2
    print(json.dumps(answer, ensure_ascii=False))
    raise SystemExit(code)

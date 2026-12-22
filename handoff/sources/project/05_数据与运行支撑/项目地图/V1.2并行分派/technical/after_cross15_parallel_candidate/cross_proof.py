"""Read only the unique actual Cross26 Wave15 terminal and replay its original review."""

import importlib.util
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys


HOME = Path(__file__).resolve().parent
LANES = HOME.parents[1]
CROSS = LANES / "cross26/wave15_after_fiscal_candidate"
ENTRY = CROSS / "run.py"
GATE = CROSS / "gate.py"
RUN_SHA = "654c6eb5f3339884e248d3df5c90fcb3b84aaefc537cfc2b085767b163bfb23c"
GATE_SHA = "8c9a248ac1c71df4726175376a92f6cf1ed84b2db697fbc2f0c52a24d808e9b8"
LOCK = LANES / "v12-heavy.lock"
PRIOR = HOME.with_name("parallel_native_candidate") / "stage_gate_candidate/after_fiscal_candidate"
ANCHOR = PRIOR / "SAME_INODE_RELEASE.json"
ANCHOR_SHA = "3e0da983d9b2381f8a89130dd29183171f7f6103a6d34b3203f0b38b4b51e677"
TASK = "cross26.00.2016.segment.160_168"
FIELDS = ("path", "device", "inode")


class Pending(ValueError):
    pass


def need(value, label):
    if not value:
        raise ValueError(label)


def pin(path):
    need(path.is_absolute() and path.resolve() == path, "NONCANONICAL_PROOF_PATH")
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def exact(path, ref):
    need(pin(path) == ref, "EXACT_CROSS15_PIN_MISMATCH:" + path.name)
    data = read(path)
    need(pin(path) == ref, "CROSS15_PROOF_CHANGED_DURING_READ:" + path.name)
    return data


def utc(value):
    result = datetime.fromisoformat(value)
    need(result.utcoffset() is not None, "PROOF_TIMEZONE_REQUIRED")
    return result


def zero(value):
    return type(value) is int and value == 0


def inode(record):
    return {key: record[key] for key in FIELDS}


def pick(cross):
    waiting = [cross / f"attempt-{ordinal:03}" / "continuation_wait/WAIT.json" for ordinal in (1, 2)]
    first, retry = (read(path) if path.is_file() else None for path in waiting)
    if first is None:
        need(retry is None, "CROSS15_RETRY_WITHOUT_FIRST_ACTUAL_WAIT")
        raise Pending("WAITING_FOR_CROSS15_ORIGINAL_PARENT")
    need(first["source"] == "ACTUAL_PARENT_WAIT" and type(first["native_exit"]) is int,
         "MALFORMED_CROSS15_ORIGINAL_PARENT")
    if zero(first["native_exit"]):
        need(retry is None, "CROSS15_TWO_ATTEMPTS_AFTER_ORIGINAL_SUCCESS")
        return waiting[0]
    if retry is None:
        raise Pending("CROSS15_FIRST_FAILURE_PRESERVED_WAITING_FOR_AUTHORIZED_COLD_RETRY")
    need(retry["source"] == "ACTUAL_PARENT_WAIT" and zero(retry["native_exit"]),
         "CROSS15_REAL_COLD_RETRY_FAILURE_PRESERVED")
    return waiting[1]


def raw_terminal(cross, anchored_inode):
    wait_path = pick(cross)
    board, attempt = wait_path.parent, wait_path.parent.parent
    wait_ref = pin(wait_path)
    wait = exact(wait_path, wait_ref)
    launch_path, slot_path = board / "LAUNCH.json", attempt / "COORDINATOR_SLOT.json"
    launch = exact(launch_path, wait["launch"])
    result_path = attempt / "NATIVE_RESULT.json"
    result_ref = pin(result_path)
    result = exact(result_path, result_ref)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == result["task"] == TASK
         and launch["pid"] == wait["pid"] and launch["slot"] == pin(slot_path)
         and wait["stdout"] == pin(board / "native.stdout") and wait["stderr"] == pin(board / "native.stderr")
         and result == read(board / "native.stdout")
         and result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED"
         and (result["keys"], result["fixed_state_samples"], result["formal_credit"]) == (16640, 14, 0)
         and result["states"] == {"HELD": 16640} and result["whole_year_complete"] is False
         and utc(launch["at"]) <= utc(wait["at"]), "CROSS15_ACTUAL_PARENT_AND_SCOPE_REQUIRED")
    phases = result["native_terminals"]
    need(set(phases) == {"compute", "check"}, "CROSS15_ORIGINAL_A_AND_B_REQUIRED")
    for kind in ("compute", "check"):
        native_ref, = phases[kind]
        path = Path(native_ref["path"])
        need(path.is_relative_to(attempt / "native") and path == attempt / "native" / TASK / (kind + ".exit.json"),
             "CROSS15_ORIGINAL_PHASE_PATH_DRIFT")
        phase = exact(path, native_ref)
        need(phase["source"] == "OWN_SUBPROCESS_WAIT" and zero(phase["native_exit"]) and phase["reason"] is None,
             "CROSS15_ACTUAL_" + kind.upper() + "_FAILED")
    closed_path = board / "SAME_INODE_RELEASE.json"
    if not closed_path.is_file():
        raise Pending("WAITING_FOR_CROSS15_ACTUAL_SAME_INODE_RELEASE")
    closed_ref = pin(closed_path)
    closed = exact(closed_path, closed_ref)
    lock = inode(closed)
    need(lock == anchored_inode == inode(result["lock_after"])
         and closed["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and closed["acquired"] is closed["closed"] is True
         and closed["native_parent_wait"] == wait_ref and closed["verification"] == result_ref
         and utc(wait["at"]) <= utc(closed["acquired_at"]) <= utc(closed["closed_at"]),
         "CROSS15_ORIGINAL_REACQUIRED_INODE_OR_CUSTODY_DRIFT")
    return dict(attempt=attempt.name, wait=wait_ref, result=result_ref, launch=wait["launch"],
                release=closed_ref, same_inode=lock, latest_at=closed["closed_at"], native_terminals=phases)


def readonly_audit(event, args):
    if event in {"fcntl.flock", "fcntl.lockf", "os.rename", "os.remove", "os.mkdir", "os.rmdir"}:
        raise ValueError("CROSS15_REVIEW_READ_ONLY:" + event)
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path == LOCK or (args[2] and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)):
            raise ValueError("CROSS15_REVIEW_READ_ONLY:" + path.name)


def original_review(attempt):
    sys.addaudithook(readonly_audit)
    entry_ref, gate_ref = pin(ENTRY), pin(GATE)
    need((entry_ref["sha256"], gate_ref["sha256"]) == (RUN_SHA, GATE_SHA), "PINNED_CROSS15_RUNTIME_DRIFT")
    sys.path.insert(0, str(CROSS))
    spec = importlib.util.spec_from_file_location("_actual_cross15_owner", ENTRY)
    real = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(real)
    need(Path(real.g.__file__).resolve() == GATE, "CROSS15_FOREIGN_IMPORT_NAMESPACE")
    candidate = real.Candidate(attempt)
    retry = candidate.retry_binding()
    review = candidate.review()
    launch_path = candidate.board / "LAUNCH.json"
    launch = read(launch_path)
    slot = pin(candidate.slot)
    need(launch["argv"] == real.command(attempt, slot)
         and launch["slot"] == slot
         and real.g.prior.process_identity(launch["pid"]) != tuple(launch["identity"]),
         "CROSS15_ORIGINAL_DISPATCH_COMMAND_OR_EXIT_DRIFT")
    if retry is not None:
        need(read(candidate.contract)["cold_retry"] == retry, "CROSS15_FORMAL_COLD_RETRY_BINDING_DRIFT")
    # The current opener list changes when the technical leader acquires the same inode.
    current_lock = inode(review.pop("current_lock"))
    return {"review": review, "same_inode": current_lock, "original_code": [entry_ref, gate_ref]}


def predecessor():
    anchor_ref = pin(ANCHOR)
    need(anchor_ref["sha256"] == ANCHOR_SHA, "SEALED_PRICE265_PREDECESSOR_INODE_DRIFT")
    anchor = exact(ANCHOR, anchor_ref)
    need(anchor["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and anchor["acquired"] is anchor["closed"] is True and anchor["path"] == str(LOCK),
         "EXACT_PRIOR_PRICE265_INODE_ANCHOR_REQUIRED")
    received = raw_terminal(CROSS, inode(anchor))
    need(utc(anchor["closed_at"]) <= utc(read(Path(received["launch"]["path"]))["at"]),
         "CROSS15_START_BEFORE_PRIOR_PRODUCTION_RELEASE")
    reply = subprocess.run([sys.executable, "-I", "-B", str(Path(__file__).resolve()), "original-review",
                            received["attempt"]], cwd=HOME.parents[4], capture_output=True, text=True, timeout=120)
    need(reply.returncode == 0, "CROSS15_ORIGINAL_READ_ONLY_REVIEW_REFUSED:" + reply.stderr.strip()[-1600:])
    observed = json.loads(reply.stdout)
    review = observed["review"]
    need(observed["same_inode"] == received["same_inode"]
         and review["actual_parent_wait"] == received["wait"] and review["original_result"] == received["result"]
         and review["native_terminals"] == received["native_terminals"]
         and review["status"] == "ISOLATED_NATIVE_SEGMENT_ADOPTION_CANDIDATE"
         and review["keys"] == 16640 and review["fixed_state_samples"] == 14 and review["formal_credit"] == 0
         and raw_terminal(CROSS, inode(anchor)) == received, "CROSS15_ORIGINAL_REVIEW_OR_TERMINAL_DRIFT")
    return received | {"review": review, "anchor": anchor_ref, "original_review_code": observed["original_code"]}


if __name__ == "__main__":
    flag, option = sys.argv[1:]
    need(__debug__ and flag == "original-review", "ONLY_CROSS15_READ_ONLY_REVIEW")
    print(json.dumps(original_review(option), ensure_ascii=False))

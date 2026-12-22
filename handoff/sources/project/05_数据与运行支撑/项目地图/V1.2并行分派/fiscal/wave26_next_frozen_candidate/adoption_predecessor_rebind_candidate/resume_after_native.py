"""Resume Wave26 receipt collection and adoption after the original native run."""

import argparse
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time


HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
ROOT = WAVE.parents[4]
NATIVE = WAVE / "attempt-001/controller_launch"
FOLLOWER = WAVE / "moderator_follow"
ADOPT = WAVE / "adoption_candidate/adopt.py"
BOARD = HERE / "moderator_resume_diagnostic"
CANDIDATE = HERE / "adopt_rebound_source.py.txt"
SCOPE = "fiscal162.202006.202007"
OWNER = "REF_REDACTED"
OLD = "d399a9dc2f745d955745d56ec9d7a08bb8176cb94baed845d5285cbc91e321b0"
NEW = "ba426e0e6ba7b49c7b9fe2a31ae5ec11c54b926d45c973b3457e47fc2e1ed259"
SEAL = "6967dd4c92e1cdcb3a7a585f06320376fea459dbdb65ce1f10be8de052a07532"
W25_SHA = "0afab8a3bb94bb00050bba2228d9ce0a1497a1e8dfe1257f02b6a30546a9b4ff"


class Pending(ValueError):
    """The original runner has not reached the recovery point."""


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def pin(path):
    need(path.resolve() == path and path.is_file(), "EXACT_RECEIPT_FILE_REQUIRED:" + str(path))
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    with path.open("x", encoding="utf-8") as out:
        json.dump(value, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    return pin(path)


def command(*args):
    return [sys.executable, "-B", str(ADOPT), "attempt-001", *args]


def now():
    return datetime.now(timezone.utc).isoformat()


def check_seal():
    seal = HERE / "REBIND_CANDIDATE_RELEASE.json"
    verified = read(seal)
    need(pin(seal)["sha256"] == SEAL and pin(CANDIDATE)["sha256"] == NEW
         and verified["candidate_entry"] == pin(CANDIDATE)
         and verified["actual_rebound_verification_exit"] == 0 and verified["formal_write"] is False,
         "PRIVATE_REBIND_VALIDATION_DRIFT")
    w25 = WAVE.parent / "wave25_next_frozen_candidate/adoption_candidate/adopt.py"
    need(pin(w25)["sha256"] == W25_SHA and verified["canonical_wave25_driver"] == pin(w25),
         "WAVE25_RECOVERED_ADOPTER_CHANGED")


def json_result(record):
    raw = record["stdout"].strip()
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        # The original release/readback commands log their full native review before the final JSON line.
        need(bool(raw), "ORIGINAL_RESULT_IS_EMPTY")
        return json.loads(raw.splitlines()[-1])


def managed_command(action):
    return [sys.executable, "-B", str(WAVE / "managed.py"), action]


def dispatch_evidence():
    paths = {name: FOLLOWER / f"{name}.json" for name in ("DISPATCH", "RELEASE")}
    if not all(path.is_file() for path in paths.values()):
        raise Pending("WAIT_FOR_ORIGINAL_WAVE26_DISPATCH_AND_RELEASE")
    wait_path, release_path = (NATIVE / name for name in ("WAIT.json", "SAME_INODE_RELEASE.json"))
    dispatch, release_step = (read(paths[name]) for name in ("DISPATCH", "RELEASE"))
    wait, release = read(wait_path), read(release_path)
    need(dispatch["exit"] == release_step["exit"] == 0 and release_step["argv"] == managed_command("controller-release")
         and json_result(dispatch) == pin(wait_path) and json_result(release_step) == pin(release_path)
         and wait["scope"] == SCOPE and wait["native_exit"] == 0 and wait["source"] == "ACTUAL_PARENT_WAIT"
         and release["acquired"] is release["closed"] is True and release["native_parent_wait"] == pin(wait_path)
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "REAL_WAVE26_DISPATCH_OR_RELEASE_CHANGED")
    return {key: pin(path) for key, path in paths.items()} | {"parent_wait": pin(wait_path), "release": pin(release_path)}


def native_evidence(evidence):
    terminal_step_path = FOLLOWER / "NATIVE_TERMINAL.json"
    if not terminal_step_path.is_file():
        execute_step("RECOVER_NATIVE_TERMINAL", managed_command("final-readback"))
        terminal_step_path = BOARD / "RECOVER_NATIVE_TERMINAL.json"
    terminal_path = NATIVE / "NATIVE_TERMINAL_READBACK.json"
    terminal, terminal_step = read(terminal_path), read(terminal_step_path)
    a, b = (terminal["native"][name] for name in ("compute", "check"))
    need(terminal_step["exit"] == 0 and terminal_step["argv"] == managed_command("final-readback")
         and json_result(terminal_step) == pin(terminal_path)
         and terminal["scope"] == terminal["wave24_scope"] == SCOPE and "wave26_scope" not in terminal
         and terminal["keys"] == 784080 and terminal["fixed_samples"] == 5832
         and terminal["parent_exit_code"] == a["exit_code"] == b["exit_code"] == 0
         and terminal["release"] == evidence["release"] and terminal["parent_actual_wait"] == evidence["parent_wait"],
         "REAL_WAVE26_NATIVE_RECEIPTS_CHANGED")
    gate_path = FOLLOWER / "ADOPTION_GATE.json"
    if not gate_path.is_file():
        gate_path = BOARD / "ORIGINAL_ADOPTION_GATE.json"
        if not gate_path.is_file():
            need(pin(ADOPT)["sha256"] == OLD, "ORIGINAL_WAVE26_GATE_MISSING_WITH_DIFFERENT_ADOPTER")
            execute_step("ORIGINAL_ADOPTION_GATE", command("gate"), expected_exit=1)
    failed = read(gate_path)
    need(failed["argv"] == command("gate") and failed["exit"] == 1 and not failed["stdout"]
         and "WAVE25_ORIGINAL_ADOPTION_DRIVER_CHANGED" in failed["stderr"],
         "DIFFERENT_ORIGINAL_GATE_OUTCOME_REQUIRES_REVIEW")
    return evidence | {"native": pin(terminal_path), "native_step": pin(terminal_step_path), "old_gate": pin(gate_path)}


def install(evidence):
    installation = BOARD / "INSTALL.json"
    saved_old = BOARD / "adopt_before_rebind.py"
    if installation.is_file():
        old = read(installation)
        need(old["native"] == evidence and old["candidate"] == pin(CANDIDATE) and old["old"] == pin(saved_old)
             and old["installed"] == pin(ADOPT), "WAVE26_EXISTS_DIFFERENT_REBIND")
        return old
    need(pin(ADOPT)["sha256"] == OLD and not saved_old.exists() and not (BOARD / "INSTALL_INTENT.json").exists(),
         "PRESERVE_UNKNOWN_WAVE26_ADOPTER_INSTALLATION")
    for name in ("ADOPTION_BINDING.json", "INDEPENDENT_REVIEW.json", "REVIEW_INVOCATION.json", "FORMAL_ACCEPTANCE.json",
                 "FINAL_READBACK.json", "post-001", "post-002"):
        need(not os.path.lexists(ADOPT.parent / name), "EXISTING_WAVE26_ADOPTION_ATTEMPT_PRESERVED:" + name)
    before = pin(ADOPT)
    save(BOARD / "INSTALL_INTENT.json", {"at": now(), "before": before, "candidate": pin(CANDIDATE), "native": evidence})
    with saved_old.open("xb") as out:
        out.write(ADOPT.read_bytes())
    need(pin(saved_old)["sha256"] == OLD, "WAVE26_OLD_SOURCE_BACKUP_MISMATCH")
    with tempfile.NamedTemporaryFile(dir=ADOPT.parent, prefix=".wave26-verified-", delete=False) as out:
        temp = Path(out.name)
        out.write(CANDIDATE.read_bytes())
        out.flush()
        os.fsync(out.fileno())
    try:
        need(pin(temp)["sha256"] == NEW and pin(ADOPT) == before, "WAVE26_INSTALL_INPUT_CHANGED")
        os.chmod(temp, stat.S_IMODE(ADOPT.stat().st_mode))
        os.replace(temp, ADOPT)
    finally:
        temp.unlink(missing_ok=True)
    need(pin(ADOPT)["sha256"] == NEW, "WAVE26_REBOUND_INSTALL_READBACK")
    installed = {"native": evidence, "candidate": pin(CANDIDATE), "old": pin(saved_old), "installed": pin(ADOPT)}
    save(installation, installed)
    return installed


def execute_step(name, argv, *, expected_exit=0):
    intent, receipt = (BOARD / filename for filename in (f"{name}_INTENT.json", f"{name}.json"))
    if receipt.is_file():
        result = read(receipt)
        need(intent.is_file() and result["intent"] == pin(intent) and result["argv"] == argv,
             "EXISTING_ADOPTION_STEP_INPUT_CHANGED:" + name)
    else:
        need(not intent.exists(), "UNKNOWN_ADOPTION_STEP_MUST_NOT_REPLAY:" + name)
        stamp = save(intent, {"argv": argv, "at": now()})
        proc = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, check=False)
        result = {"argv": argv, "intent": stamp, "exit": proc.returncode, "stdout": proc.stdout, "stderr": proc.stderr, "at": now()}
        save(receipt, result)
    need(result["exit"] == expected_exit,
         f"ACTUAL_WAVE26_ADOPTION_STEP_{name}_PRESERVED: {result['exit']}: {result['stderr'][-1000:]}")
    return result


def step(name, *args):
    return json_result(execute_step(name, command(*args)))


def resume(wait_seconds):
    need(__debug__ and os.environ.get("CODEX_THREAD_ID") == OWNER and wait_seconds >= 0, "ORIGINAL_COORDINATOR_REQUIRED")
    deadline = time.monotonic() + wait_seconds
    BOARD.mkdir(exist_ok=True)
    with (BOARD / "watch.lock").open("ab") as watcher:
        fcntl.flock(watcher.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        while True:
            try:
                dispatch = dispatch_evidence()
                break
            except Pending as wait:
                if not (BOARD / "FIRST_WAIT.json").exists():
                    save(BOARD / "FIRST_WAIT.json", {"status": "WAITING_FOR_NATIVE", "reason": str(wait), "pid": os.getpid(), "at": now()})
                if (remaining := deadline - time.monotonic()) <= 0:
                    raise
                time.sleep(min(10, remaining))
        with (FOLLOWER / "watch.lock").open("r+b") as old_watcher:
            fcntl.flock(old_watcher.fileno(), fcntl.LOCK_EX)
            need(dispatch_evidence() == dispatch, "NATIVE_RECEIPT_CHANGED_BEFORE_ADOPTION")
            evidence = native_evidence(dispatch)
            installed = install(evidence)
            gate = step("GATE", "gate")
            need(gate["scope"] == SCOPE and gate["native"]["native_readback"] == evidence["native"]
                 and gate["native"]["release"] == evidence["release"], "REBOUND_GATE_FROM_OTHER_NATIVE_RUN")
            review = step("REVIEW", "review-once")
            binding, comparison = (pin(ADOPT.parent / n)["sha256"] for n in ("ADOPTION_BINDING.json", "INDEPENDENT_REVIEW.json"))
            need(review["post_argv"] == command("post", binding, comparison), "REBOUND_FORMAL_INPUTS_CHANGED")
            post = step("POST", "post-once", binding, comparison)
            final = step("FINAL", "final-readback")
            formal_path = ADOPT.parent / "FORMAL_ACCEPTANCE.json"
            formal = read(formal_path)
            need(post == final == read(ADOPT.parent / "FINAL_READBACK.json") and final["status"] == "WAVE26_FISCAL128_READBACK"
                 and final["scope"] == SCOPE and final["formal_receipt"] == pin(formal_path)
                 and (formal["official_months"], formal["official_keys"], formal["repeat_added"]) == (128, 49305672, 0),
                 "REBOUND_WAVE26_WRONG_FORMAL_RESULT")
            return {"status": final["status"], "formal_readback": pin(ADOPT.parent / "FINAL_READBACK.json"), "installation": installed}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preview", "follow"))
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    try:
        check_seal()
        result = dispatch_evidence() if args.action == "preview" else resume(args.wait_seconds)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except Pending as issue:
        print(json.dumps({"status": "PENDING_NO_ADOPTION_ACTION", "reason": str(issue)}))
        raise SystemExit(75)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "REFUSED_PRESERVE_EXISTING_WAVE26", "reason": str(issue)}))
        raise SystemExit(2)

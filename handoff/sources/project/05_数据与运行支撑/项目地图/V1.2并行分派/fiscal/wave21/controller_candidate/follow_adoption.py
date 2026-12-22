"""Review once and derive the post command solely from validated on-disk receipts."""

import json
import os
from pathlib import Path
import subprocess
import sys

import wave21_run as native


HOME, A = native.ROOT, native.A
ENTRY = HOME / "wave21_adopt.py"
STATUS = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE21_EVIDENCE"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def note(path, value):
    with path.open("x", encoding="utf-8") as out:
        json.dump(value, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    return A.pin(path)


def recorded_post(home, entry, python):
    review_path, binding_path, terminal_path = [
        home / name for name in ("INDEPENDENT_REVIEW.json", "ADOPTION_BINDING.json", "NATIVE_TERMINAL_READBACK.json")
    ]
    require(all(path.is_file() and path.resolve() == path for path in (review_path, binding_path, terminal_path)),
            "REVIEW_BINDING_AND_ACTUAL_TERMINAL_REQUIRED")
    review_ref, binding_ref, terminal_ref = map(A.pin, (review_path, binding_path, terminal_path))
    review, binding, terminal = [A.read(A.checked(ref)) for ref in (review_ref, binding_ref, terminal_ref)]
    require(review["status"] == STATUS and review["scope"] == binding["task_id"] == terminal["scope"] == native.SCOPE
            and review["binding"] == binding_ref and review["driver"] == A.pin(entry)
            and review["original_terminals"] == binding["terminal"] == terminal_ref
            and binding["verification"] == terminal["production_verification"]
            and binding["frozen_keys"] == native.KEYS and binding["scope"] == native.PERIODS
            and terminal["parent_exit_code"] == 0 and terminal["fixed_samples"] == native.SAMPLES
            and review["official_added"] == 0, "EXACT_PRIVATE_REVIEW_RECEIPT_REQUIRED")
    return [str(python), "-B", str(entry), "post", binding_ref["sha256"], review_ref["sha256"]]


def review_once(home, entry, python, timeout=600):
    review, marker, wait = [home / name for name in (
        "INDEPENDENT_REVIEW.json", "REVIEW_INVOCATION.json", "REVIEW_PROCESS_WAIT.json")]
    if review.is_file():
        if marker.is_file():
            require(wait.is_file(), "ORIGINAL_REVIEW_ATTEMPT_FAILED_OR_WAIT_UNOBSERVED")
            terminal = A.read(wait)
            require(terminal["source"] == "ACTUAL_PARENT_WAIT" and type(terminal["native_exit"]) is int
                    and terminal["native_exit"] == 0 and terminal["invocation"] == A.pin(marker)
                    and terminal["stdout"] == A.pin(home / "review.stdout")
                    and terminal["stderr"] == A.pin(home / "review.stderr"),
                    "ORIGINAL_REVIEW_ATTEMPT_FAILED_OR_WAIT_UNOBSERVED")
        return recorded_post(home, entry, python)
    require(not marker.exists(), "ORIGINAL_REVIEW_ATTEMPT_PRESERVED_NO_AUTOMATIC_RETRY")
    command = [str(python), "-B", str(entry), "review"]
    receipt = note(marker, dict(argv=command, at=A.now(), issuer_pid=os.getpid()))
    stdout, stderr = home / "review.stdout", home / "review.stderr"
    with stdout.open("xb") as out, stderr.open("xb") as err, subprocess.Popen(
        command, stdout=out, stderr=err, start_new_session=True,
    ) as child:
        try:
            code = child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            child.terminate()
            try:
                code = child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                code = child.wait()
    note(wait, dict(source="ACTUAL_PARENT_WAIT", native_exit=code, pid=child.pid, at=A.now(), invocation=receipt,
                    stdout=A.pin(stdout), stderr=A.pin(stderr)))
    require(code == 0, "ORIGINAL_REVIEW_FAILED_PRESERVE_ACTUAL_ATTEMPT")
    return recorded_post(home, entry, python)


def verified_native_release():
    observed = native.terminal_readback()
    release = A.read(native.BOARD / "SAME_INODE_RELEASE.json")
    wait = A.read(A.checked(observed["parent_actual_wait"]))
    require(release["native_parent_wait"] == observed["parent_actual_wait"]
            and release["production_verification"] == observed["production_verification"]
            and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and release["acquired"] is release["closed"] is True
            and {k: release[k] for k in observed["published_under_same_inode"]} == observed["published_under_same_inode"]
            and native.handoff.clock(wait["at"]) <= native.handoff.clock(release["acquired_at"])
            <= native.handoff.clock(release["closed_at"]), "EXACT_WAVE21_NATIVE_RELEASE_REQUIRED")


def run():
    require(os.environ.get("CODEX_THREAD_ID") == native.ISSUER, "EXACT_CONTROLLER_CHAT_REQUIRED")
    verified_native_release()
    post = review_once(HOME, ENTRY, A.PYTHON)
    formal = HOME / "FORMAL_ACCEPTANCE.json"
    if not formal.is_file():
        return subprocess.run(post, check=False).returncode
    current = A.read(formal)
    require(current["status"] == "PASS_FISCAL_201908_201909_OFFICIAL" and current["task"] == native.SCOPE
            and current["original_journal_review"] == A.pin(HOME / "INDEPENDENT_REVIEW.json")
            and A.pin(Path(current["formal_index"]["path"])) == current["formal_index"]
            and current["repeat_added"] == 0 and current["official_months"] == 118
            and current["official_keys"] == 45401796, "EXISTING_FORMAL_RECEIPT_DRIFT")
    print(json.dumps(dict(status="EXISTING_FORMAL_RECEIPT_REUSED", receipt=A.pin(formal)), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    assert __debug__ and not sys.argv[1:]
    try:
        raise SystemExit(run())
    except (ValueError, OSError, KeyError, AssertionError) as error:
        print(json.dumps(dict(status="REVIEW_OR_POST_REFUSED", reason=str(error)), ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

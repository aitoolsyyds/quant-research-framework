"""Finish exactly one Wave22 attempt after its original parent has really exited."""

import argparse
import fcntl
import json
import os
import subprocess
import time

from native_candidate import controller
from readiness import HERE, ISSUER, PROJECT, SCOPE, pin, pinned_json, require


PY = PROJECT / ".venv-qlib/bin/python"
NATIVE = HERE / "native_candidate"
ADOPT = HERE / "adoption_candidate/adopt.py"
FORMAL = ADOPT.parent / "FORMAL_ACCEPTANCE.json"


class Waiting(RuntimeError):
    pass


def publish(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    ref = pin(path)
    require(pinned_json(ref) == value, "WAVE22_FINISH_RECEIPT_NOT_READABLE")
    return ref


def result(argv, timeout):
    completed = subprocess.run(argv, cwd=PROJECT, check=False, capture_output=True, text=True, timeout=timeout)
    require(completed.returncode == 0, f"ORIGINAL_COMMAND_EXIT_{completed.returncode}: {completed.stderr.strip()}")
    return json.loads(completed.stdout.strip().splitlines()[-1])


def wait_native(attempt, entry, timeout, poll):
    board = attempt / "controller_launch"
    launched = pin(board / "LAUNCH.json")
    launch = pinned_json(launched)
    require(launch["scope"] == SCOPE and launch["source"] == "ACTUAL_CHILD_LAUNCH"
            and launch["staged"] == pin(attempt / "STAGING.json")
            and launch["order"] == pin(attempt / "CONTROLLER_ORDER.json")
            and launch["argv"] == [str(PY), "-B", "-u", str(entry), "run",
                                   launch["staged"]["sha256"], launch["order"]["sha256"]],
            "WAVE22_EXACT_NATIVE_LAUNCH_REQUIRED")
    deadline = time.monotonic() + timeout
    path = board / "WAIT.json"
    print(json.dumps({"status": "WAITING_FOR_WAVE22_NATIVE_PARENT", "pid": launch["pid"],
                      "dispatcher_pid": launch["dispatcher_pid"], "scope": SCOPE}), flush=True)
    while not path.is_file():
        current = controller.A.process_identity(launch["pid"])
        dispatcher = controller.A.process_identity(launch["dispatcher_pid"])
        if path.is_file():
            break
        require((current is not None and list(current) == launch["identity"]) or
                (current is None and dispatcher is not None), "WAVE22_PARENT_LOST_WITHOUT_ACTUAL_WAIT")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise Waiting("WAVE22_ACTUAL_PARENT_STILL_PROCESSING")
        time.sleep(min(remaining, poll))
    waited = pin(path)
    wait = pinned_json(waited)
    require(wait["scope"] == SCOPE and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["pid"] == launch["pid"]
            and wait["launch"] == launched and type(wait["native_exit"]) is int and wait["native_exit"] == 0
            and wait["stdout"] == pin(board / "native.stdout") and wait["stderr"] == pin(board / "native.stderr"),
            f"WAVE22_PARENT_FAILURE_PRESERVE:{wait['native_exit']}")
    return waited


def post(owner, argv, diary):
    require(argv[:5] == [str(PY), "-B", str(ADOPT), owner, "post"] and len(argv) == 7,
            "WAVE22_EXACT_ADOPTION_POST_COMMAND_REQUIRED")
    intent, waited = diary / "POST_INTENT.json", diary / "POST_WAIT.json"
    if intent.exists():
        proof = pinned_json(pin(waited))
        require(proof["exit"] == 0 and proof["intent"] == pin(intent) and FORMAL.is_file(),
                "EXISTING_WAVE22_POST_ATTEMPT_REQUIRES_READBACK")
        return result(argv, 300)
    intent_ref = publish(intent, {"argv": argv, "at": controller.A.now()})
    out, err = diary / "post.stdout", diary / "post.stderr"
    with out.open("xb") as stdout, err.open("xb") as stderr:
        child = subprocess.Popen(argv, cwd=PROJECT, stdout=stdout, stderr=stderr, start_new_session=True)
        launch = publish(diary / "POST_LAUNCH.json", {"pid": child.pid, "at": controller.A.now(), "intent": intent_ref})
        try:
            code = child.wait(timeout=300)
        except subprocess.TimeoutExpired as error:
            raise Waiting("WAVE22_POST_STILL_UNSETTLED_PRESERVE_INTENT") from error
    publish(waited, {"source": "ACTUAL_PARENT_WAIT", "exit": code, "pid": child.pid, "at": controller.A.now(),
                     "intent": intent_ref, "launch": launch, "stdout": pin(out), "stderr": pin(err)})
    require(code == 0 and FORMAL.is_file(), f"WAVE22_FORMAL_POST_FAILED:{code}")
    return result(argv, 300)


def follow(owner, timeout, poll):
    require(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_COORDINATOR_REQUIRED")
    attempt = NATIVE / owner
    entry = NATIVE / ("run.py" if owner == "attempt-001" else "retry.py")
    diary = HERE / f"{owner}-finish"
    diary.mkdir(exist_ok=True)
    with (diary / "follower.lock").open("ab") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        wait = wait_native(attempt, entry, timeout, poll)
        release = attempt / "controller_launch/SAME_INODE_RELEASE.json"
        if not release.is_file():
            require(result([str(PY), "-B", str(entry), "controller-release"], 300) == pin(release),
                    "WAVE22_RELEASE_NOT_PUBLISHED")
        terminal = result([str(PY), "-B", str(entry), "final-readback"], 300)
        readback = pinned_json(terminal, attempt / "controller_launch/NATIVE_TERMINAL_READBACK.json")
        require(readback["parent_actual_wait"] == wait and readback["release"] == pin(release)
                and readback["keys"] == 779868 and readback["fixed_samples"] == 5832,
                "WAVE22_NATIVE_READBACK_WRONG_ATTEMPT")
        gate = result([str(PY), "-B", str(ADOPT), owner, "gate"], 300)
        require(gate["scope"] == SCOPE and gate["attempt"] == owner, "WAVE22_ADOPTION_GATE_SCOPE")
        review = result([str(PY), "-B", str(ADOPT), owner, "review-once"], 660)
        formal = post(owner, review["post_argv"], diary)
        require(formal["repeat_added"] == 0 and formal["read_back_three_books"] is True
                and (formal["official_months"], formal["official_keys"]) == (120, 46181664),
                "WAVE22_FORMAL_THREE_BOOK_READBACK_REQUIRED")
        final = {"status": "WAVE22_FISCAL120_READBACK", "scope": SCOPE, "parent_wait": wait,
                 "terminal": terminal, "formal_receipt": pin(FORMAL), "repeat": formal}
        saved = diary / "FINAL_READBACK.json"
        if saved.is_file():
            require(pinned_json(pin(saved)) == final, "EXISTING_WAVE22_FINAL_READBACK_DRIFT")
        else:
            publish(saved, final)
        return final


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("attempt", choices=("attempt-001", "attempt-002"))
    parser.add_argument("--wait-seconds", type=int, default=10800)
    parser.add_argument("--poll", type=int, default=5)
    args = parser.parse_args()
    try:
        require(0 <= args.wait_seconds <= 14400 and 1 <= args.poll <= 30, "WAVE22_BOUNDED_WAIT_REQUIRED")
        print(json.dumps(follow(args.attempt, args.wait_seconds, args.poll), ensure_ascii=False))
    except Waiting as error:
        print(json.dumps({"status": "WAITING", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
    except (AssertionError, ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_PRESERVE_ATTEMPT", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)

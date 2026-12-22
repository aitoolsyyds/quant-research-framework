"""Use the original Wave33 joint transaction after actual paired independent review."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import proof as P
import transaction as T
from contract import ISSUER, PAIR, ROOT, checked, contract, need, pin, read, read_pin
from pair_parent import runtime
from fiscal_gate import Pending, timestamp, zero
from custody import CONTROL
from prepare_pair import publish

HERE, ENTRY = P.HERE, Path(__file__).resolve()
OUT, FINAL = HERE / "FORMAL_POST.json", HERE / "FINAL_READBACK.json"
POST = "POST_REAL_DAILY11_2024_MONTH46_2019_AFTER_FISCAL146_AND_CROSS144_152"
PINNED_REVIEW = HERE / "proof.py"
STATUS = "NATIVE_PAIR_FORMAL_READBACK_PASSED"


def now():
    return datetime.now(timezone.utc).isoformat()


def coordinator():
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ORIGINAL_COORDINATOR_REQUIRED")


def adoption_release():
    root = HERE / "RELEASE.json"
    ref = pin(root)
    release = read_pin(ref)
    members = {"adopt.py", "proof.py", "transaction.py", "native_identity_readonly.py",
               "custody.py", "baseline.py", "derive_adoption.py", "rehearse_private.py"}
    need(release["status"] == "DAY11_MONTH46_FORMAL_ADOPTION_WIRING_ONLY" and release["pair"] == PAIR
         and set(release["members"]) == members, "EXACT_RETRY002_FORMAL_ADOPTION_RELEASE_REQUIRED")
    need(all(pin(HERE / name) == item for name, item in release["members"].items()),
         "RETRY002_FORMAL_ADOPTION_RELEASE_SOURCE_CHANGED")
    return ref


def plan(name):
    evidence = P.physical(name)
    return {"issuer_chat": ISSUER, "decision": POST, "pair": PAIR,
            "books": evidence["formal_three_books_before"], "admission_source": pin(ENTRY),
            "formal_output": str(OUT), "physical_review_source": pin(PINNED_REVIEW), "adoption_release": adoption_release(), "evidence": evidence}


def check_grant(ref, candidate):
    path = Path(ref["path"])
    need(path.parent == HERE and path.suffix == ".json" and path.resolve() == path, "EXACT_LOCAL_EXPLICIT_GRANT_REQUIRED")
    need(read_pin(ref) == candidate, "COORDINATOR_GRANT_DOES_NOT_MATCH_REAL_PAIR_EVIDENCE")


def original_post(candidate):
    evidence = candidate["evidence"]
    pair = T.journal_module()
    month, day = pair.writers()
    L = month.L
    control, work = month.shared.CTL, month.shared.WORK
    need(control == CONTROL, "ORIGINAL_THREE_BOOK_TARGET_PATH_DRIFT")
    records = [read_pin(evidence["month"]), evidence["daily"]]
    need(timestamp(read_pin(evidence["same_inode_release"])["closed_at"]) <= timestamp(L.now()),
         "FORMAL_POST_CANNOT_PRECEDE_ORIGINAL_INODE_CLOSE")
    with L.writer(work):
        result = T.changes_and_readback(pair, month, day, control, work, records, evidence)
        need(result["counts"] == T.AFTER, "EXACT_PROJECTED_913_671_COUNTS_CHANGED")
        value = {"status": STATUS, "scope": PAIR, "events": result["events"], "pair": evidence["pair"],
                 "counts": result["counts"], "repeat_added": 0, "parent_actual_wait": evidence["parent_wait"],
                 "same_inode_release": evidence["same_inode_release"], "wave35_formal146": evidence["fiscal146"],
                 "daily_candidate": evidence["daily"], "month_candidate": evidence["month"],
                 "key_total_this_pair": 102974, "sample_total_this_pair": 1536, "formal_write": True}
        if OUT.exists():
            need(not result["added"] and not result["recovered"] and read(OUT) == value, "PRESERVE_EXISTING_DIFFERENT_FORMAL_RECORD")
        else:
            publish(OUT, value)
    return {"status": STATUS, "formal_post": pin(OUT), "repeat_added": 0,
            "invocation_added": result["added"], "recovered": result["recovered"]}


def post_args(name, ref, ordinal):
    return [sys.executable, "-I", "-B", str(ENTRY), "post-for-coordinator", "--job", name,
            "--grant", ref["path"], "--grant-sha256", ref["sha256"], "--attempt", str(ordinal)]


def attempt(ordinal):
    need(ordinal in (1, 2), "EXACT_CURRENT_POST_ATTEMPT_REQUIRED")
    return HERE / f"post-{ordinal:03}"


def original_post_identity(pid):
    installed = contract()[0]["installed"]
    _, process_identity, _ = runtime(installed)
    return process_identity(pid)


def post_identity(pid):
    # Both parent and final-readback may have already loaded the protected runtime.
    # Ask the original identity reader once in a fresh interpreter.
    worker = HERE / "native_identity_readonly.py"
    need(T.sha256(worker.read_bytes()).hexdigest() == "9f415261d2f5625e452145e0fad9abe36ed29cf7084b4906f8582314840f59a2", "EXACT_CLEAN_IDENTITY_SOURCE_DRIFT")
    command = [sys.executable, "-I", "-B", str(worker), str(pid)]
    child = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=20, check=False)
    need(child.returncode == 0 and not child.stderr, "CLEAN_ORIGINAL_IDENTITY_PROCESS_FAILED")
    result = json.loads(child.stdout)
    need(result["requested_pid"] == pid, "EXACT_CLEAN_IDENTITY_PROCESS_SCOPE")
    return None if result["identity"] is None else tuple(result["identity"])


def post_child(name, grant, ordinal):
    coordinator()
    board = attempt(ordinal)
    launch_path = board / "POST_LAUNCH.json"
    deadline = time.monotonic() + 8
    while not launch_path.is_file() and time.monotonic() < deadline:
        time.sleep(.025)
    launch = read_pin(pin(launch_path))
    intent = read_pin(pin(board / "POST_INTENT.json"))
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == os.getpid()
         and launch["parent"] == os.getppid() and launch["intent"] == pin(board / "POST_INTENT.json")
         and post_identity(os.getpid()) == tuple(launch["identity"])
         and intent["grant"] == grant and intent["job"] == name and intent["argv"] == post_args(name, grant, ordinal),
         "ACTUAL_COORDINATOR_FORMAL_PARENT_REQUIRED")
    candidate = plan(name)
    check_grant(grant, candidate)
    return original_post(candidate)


def read_wait(board, name, grant, ordinal):
    path = board / "POST_WAIT.json"
    if not path.is_file():
        raise Pending("ORIGINAL_FORMAL_PARENT_WAIT_MISSING_PRESERVE_ATTEMPT")
    wait_ref = pin(path)
    waited = read_pin(wait_ref)
    launch = R_exact(waited["launch"], board / "POST_LAUNCH.json")
    intent = R_exact(launch["intent"], board / "POST_INTENT.json")
    need(waited["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and waited["pid"] == launch["pid"] and type(waited["native_exit"]) is int
         and launch["identity"][0] == launch["pid"] and post_identity(waited["pid"]) != tuple(launch["identity"])
         and intent["argv"] == post_args(name, grant, ordinal) and intent["job"] == name and intent["grant"] == grant
         and waited["stdout"] == pin(board / "post.stdout") and waited["stderr"] == pin(board / "post.stderr")
         and timestamp(intent["at"]) <= timestamp(launch["at"]) <= timestamp(waited["at"]),
         "EXACT_FORMAL_PARENT_INTENT_LAUNCH_WAIT_REQUIRED")
    return wait_ref, waited


def R_exact(ref, path):
    need(Path(ref["path"]) == path, "EXACT_POST_RECEIPT_CANONICAL_PATH_REQUIRED")
    return read_pin(ref)


def final_readback(name, grant, *, seal=False):
    accepted = plan(name)
    check_grant(grant, accepted)
    seen = [read_wait(attempt(i), name, grant, i) for i in (1, 2) if attempt(i).is_dir()]
    need(seen and zero(seen[-1][1]["native_exit"]) and all(not zero(row["native_exit"]) for _, row in seen[:-1]),
         "UNIQUE_ORIGINAL_SUCCESSFUL_FORMAL_PARENT_WAIT_REQUIRED")
    as_ref, wait = seen[-1]
    reply = json.loads(checked(wait["stdout"]).read_text().strip().splitlines()[-1])
    formal = read_pin(pin(OUT))
    expected = accepted["evidence"]
    pair = T.journal_module()
    month, _ = pair.writers()
    before = accepted["books"][month.L.EVENTS]
    raw = (CONTROL / month.L.EVENTS).read_bytes()
    need(T.sha256(raw[:before["bytes"]]).hexdigest() == before["sha256"], "ORIGINAL_FORMAL_EVENT_PREFIX_MOVED")
    snap = month.shared.snapshot(CONTROL)
    entries, emitted = T.scope_events(snap["raw"], month.L)
    records = [read_pin(expected["month"]), expected["daily"]]
    T.validate_events(emitted, records)
    first = entries.index(emitted[0])
    suffix = [json.loads(line) for line in raw[before["bytes"]:].splitlines()]
    need(entries[first:first + 2] == suffix[:2] == formal["events"] == emitted and formal["scope"] == PAIR
         and formal["parent_actual_wait"] == expected["parent_wait"] and formal["same_inode_release"] == expected["same_inode_release"]
         and formal["wave35_formal146"] == expected["fiscal146"]
         and formal["counts"] == T.AFTER and formal["repeat_added"] == reply["repeat_added"] == 0
         and reply["formal_post"] == pin(OUT) and reply["status"] == STATUS
         and timestamp(emitted[0]["at"]) <= timestamp(emitted[1]["at"]) <= timestamp(wait["at"])
         and pin(CONTROL / month.L.INDEX) == accepted["books"][month.L.INDEX],
         "ORIGINAL_JOINT_FORMAL_ACTUAL_READBACK_DRIFT")
    value = {"status": STATUS, "scope": PAIR, "formal_post": pin(OUT), "formal_grant": grant,
             "post_wait": as_ref, "formal_events": emitted, "counts": formal["counts"],
             "native_wait": expected["parent_wait"], "native_result": expected["pair"], "native_readback": expected["native_readback"],
             "same_inode_release": expected["same_inode_release"], "fiscal_final": expected["fiscal146"]["final"],
             "cross_predecessor": expected["fiscal146"]["cross_if_preceded"],
             "key_total_this_pair": 102974, "sample_total_this_pair": 1536, "repeat_added": 0, "at": wait["at"]}
    if FINAL.is_file():
        existing = read(FINAL)
        need(all(existing[k] == v for k, v in value.items()), "PRESERVE_EXISTING_DIFFERENT_FINAL_READBACK")
        return existing
    projected = pair.original.totals(snap, month.L, T.MONTH_AXIS, T.DAY_AXIS)
    need(projected == T.AFTER and len(suffix) == 2 and month.shared.snapshot(CONTROL) == snap,
         "FIRST_ACTUAL_THREE_BOOK_READBACK_NOT_IDENTICAL_TO_JOINT_POST")
    value["formal_books"] = T.bytes_pins(snap["raw"], CONTROL)
    if seal:
        coordinator()
        publish(FINAL, value)
    return value


def post_once(name, grant, ordinal):
    coordinator()
    base = plan(name)
    check_grant(grant, base)
    board = attempt(ordinal)
    if board.is_dir():
        _, ended = read_wait(board, name, grant, ordinal)
        if not zero(ended["native_exit"]):
            raise ValueError("ORIGINAL_FORMAL_ATTEMPT_FAILED_PRESERVE:" + str(ended["native_exit"]))
        return final_readback(name, grant, seal=True)
    if ordinal == 2:
        _, failed = read_wait(attempt(1), name, grant, 1)
        need(not zero(failed["native_exit"]), "POST_RESUME_ONLY_AFTER_ACTUAL_FIRST_FAILURE")
    else:
        need(not attempt(2).exists(), "POST_RESUME_OWNER_EXISTS_PRESERVE")
    need(not OUT.exists() or ordinal == 2, "FORMAL_POST_ALREADY_EXISTS_WITHOUT_THIS_ACTUAL_ATTEMPT")
    board.mkdir()
    argv = post_args(name, grant, ordinal)
    intent = publish(board / "POST_INTENT.json", {"job": name, "grant": grant, "argv": argv, "at": now()})
    stdout, stderr = board / "post.stdout", board / "post.stderr"
    with stdout.open("xb") as out, stderr.open("xb") as err, subprocess.Popen(
        argv, cwd=ROOT, stdout=out, stderr=err, start_new_session=True
    ) as child:
        identity = post_identity(child.pid)
        launched = publish(board / "POST_LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "intent": intent,
                          "pid": child.pid, "identity": list(identity) if identity else None,
                          "parent": os.getpid(), "at": now()})
        rc = child.wait()
    publish(board / "POST_WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "native_exit": rc,
             "launch": launched, "stdout": pin(stdout), "stderr": pin(stderr), "at": now()})
    need(zero(rc), f"ORIGINAL_FORMAL_POST_FAILED_PRESERVE:{rc}")
    return final_readback(name, grant, seal=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("gate", "review", "plan", "post-once", "post-resume",
                                         "post-for-coordinator", "final-readback"))
    parser.add_argument("--job", required=True)
    parser.add_argument("--grant", type=Path)
    parser.add_argument("--grant-sha256")
    parser.add_argument("--attempt", type=int)
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_PYTHON_I_B_REQUIRED")
    if args.mode == "gate":
        _, chain = P.actual(args.job)
        return {"status": "RELEASED_NATIVE_PAIR_READY_FOR_ORIGINAL_REVIEW", "evidence": chain, "formal_write": False}
    if args.mode == "review":
        return {"status": "ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED", "evidence": P.physical(args.job, retain=True),
                "formal_write": False}
    if args.mode == "plan":
        return plan(args.job)
    if args.mode in ("post-once", "post-resume", "post-for-coordinator"):
        coordinator()
    need(args.grant is not None and args.grant.is_absolute() and args.grant.parent == HERE
         and pin(args.grant)["sha256"] == args.grant_sha256, "EXACT_LOCAL_COORDINATOR_GRANT_REQUIRED")
    grant = pin(args.grant)
    if args.mode == "final-readback":
        return final_readback(args.job, grant)
    if args.mode == "post-for-coordinator":
        return post_child(args.job, grant, args.attempt)
    return post_once(args.job, grant, 1 if args.mode == "post-once" else 2)


if __name__ == "__main__":
    try:
        value, code = main(), 0
    except Pending as error:
        value, code = {"status": "PENDING_NO_FORMAL_WRITE", "reason": str(error)}, 75
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as error:
        value, code = {"status": "REFUSED_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(value, ensure_ascii=False))
    raise SystemExit(code)

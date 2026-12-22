"""Read the one actual recovered fiscal-to-Cross transition without dropping old failures."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from types import ModuleType

HERE = Path(__file__).resolve().parent
V2 = HERE.parent / "after_cross016_024_candidate"
SOURCE = V2 / "predecessor.py"
SOURCE_SHA = "ece0909d3403226c6d52f7aff6f266dba31d9e9231d8057d1e33186927274c57"
OLD_FAILURE_SHA = "412cfa8566ac5a674b099cd1439c72b6c1388c80b442fe9599af9a2e939a59e7"
POST_SOURCE_SHA = "4a0126ca8e21bf763d9cbfb8365132c03297e0c2ce965ebe7a246face74aad67"

raw = SOURCE.read_bytes()
if SOURCE.resolve() != SOURCE or sha256(raw).hexdigest() != SOURCE_SHA:
    raise ValueError("EXACT_195372_V2_PREDECESSOR_SOURCE_DRIFT")
v2 = ModuleType("_195372_v2_succeeded_transition")
v2.__file__ = str(SOURCE)
exec(compile(raw, str(SOURCE), "exec"), vars(v2))

Pending, need, pin, read, exact, order, zero = v2.Pending, v2.need, v2.pin, v2.read, v2.exact, v2.order, v2.zero
PROJECT, LANES, LOCK, stream_refs = v2.PROJECT, v2.LANES, v2.LOCK, v2.stream_refs
timestamp, inode, preview_idle = v2.timestamp, v2.inode, v2.preview_idle
OLD = v2.TRANSITION
ACTUAL = v2.FOLLOW / "actual_release_argument_recovery/formal_succeeded_cross_resume"
POST_SOURCE = v2.FOLLOW / "actual_release_argument_recovery/formal_parent_resume/01-post-resume.WAIT.json"
POST_PROGRAM = v2.O.ADOPT / "adopt.py"
PROJECTED = {"status", "at", "fiscal_formal", "cross_terminal", "cross_formal_bucket_credit"}
ADDED = {"actual_recovery_receipt", "earlier_failure_preserved", "actual_post_resume_source"}


def original_wait(folder, name, entry, args, first=None):
    path = folder / (name + ".WAIT.json")
    ref = pin(path)
    waited = exact(ref, path)
    launch = exact(waited["launch"], folder / (name + ".LAUNCH.json"))
    need(zero(waited["exit"]) and type(waited["pid"]) is int and waited["pid"] > 1
         and waited["pid"] == launch["pid"] and type(waited["stdout"]) is str
         and launch["argv"] == [str(v2.PY), "-I", "-B", str(entry), *args],
         "EXACT_SUCCESSFUL_ORIGINAL_RECOVERY_CHILD_REQUIRED:" + name)
    if first:
        order(first, launch["at"], waited["at"])
    else:
        order(launch["at"], waited["at"])
    return ref, waited


def actual_formal_stdout(record):
    lines = record["stdout"].strip().splitlines()
    allowed = r"PREPARED_IO_ALLOWLIST_PASSED 709 350760923|INDEPENDENT_NUMERIC_CASES 5832 ZERO_DIFFERENCES|OUTPUT_CLOSURE_128_COMMITS_896_PARQUET [0-9]+"
    need(lines and all(re.fullmatch(allowed, line) for line in lines[:-1]),
         "UNEXPECTED_WAVE27_ORIGINAL_FORMAL_STDOUT")
    return json.loads(lines[-1])


def recovered(start):
    failure_path = OLD / "FAILURE.json"
    failure_ref = pin(failure_path)
    old_failure = exact(failure_ref, failure_path)
    need(failure_ref["sha256"] == OLD_FAILURE_SHA and old_failure["status"] == "STOPPED_PRESERVE_ACTUAL_RECEIPTS",
         "EXACT_PRESERVED_WAVE27_TO_CROSS_FAILURE_REQUIRED")
    original_result = OLD / "RESULT.json"
    actual_result = ACTUAL / "RESULT.json"
    if not original_result.is_file() or not actual_result.is_file():
        raise Pending("WAIT_EXACT_WAVE27_CROSS_RECOVERY_ACTUAL_TERMINAL_AND_PROJECTION")
    if (ACTUAL / "FAILURE.json").is_file():
        raise Pending("WAIT_ORIGINAL_SUCCESSOR_RECOVERY_FAILURE_REVIEW")
    final_ref = pin(original_result)
    result = exact(final_ref, original_result)
    need(set(result) == PROJECTED | ADDED and result["earlier_failure_preserved"] == failure_ref,
         "WRONG_PRESERVED_FAILURE_OR_RECOVERY_PROJECTION_FIELDS")
    actual = exact(result["actual_recovery_receipt"], actual_result)
    need(set(actual) == PROJECTED and actual == {key:result[key] for key in PROJECTED}
         and actual["status"] == "FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK"
         and zero(actual["cross_formal_bucket_credit"]), "WRONG_RECOVERY_PROJECTION_OR_CROSS_CREDIT")

    posted = exact(result["actual_post_resume_source"], POST_SOURCE)
    need(result["actual_post_resume_source"]["sha256"] == POST_SOURCE_SHA and zero(posted["exit"]),
         "EXACT_PRIOR_SUCCESSFUL_POST_RESUME_CHILD_REQUIRED")
    start_ref = pin(ACTUAL / "START.json")
    owner = exact(start_ref, ACTUAL / "START.json")
    need(type(owner["pid"]) is int and owner["pid"] > 1 and owner["post_receipt"] == result["actual_post_resume_source"],
         "EXACT_ORIGINAL_CROSS_RECOVERY_COORDINATOR_REQUIRED")
    official = exact(actual["fiscal_formal"], v2.O.ADOPT / "FINAL_READBACK.json")
    fiscal_notice = read(ACTUAL / "FISCAL_POSTED.json")
    need(fiscal_notice["result"] == actual["fiscal_formal"]
         and official["status"] == "WAVE27_FISCAL130_READBACK" and official["scope"] == v2.O.FISCAL_SCOPE,
         "RECOVERY_POINTS_TO_WRONG_ACTUAL_FORMAL_SCOPE")
    post_ref, post = original_wait(ACTUAL, "01-actual-final-readback", POST_PROGRAM, ["attempt-001", "final-readback"], owner["at"])
    # The reviewed formal parent and the actual independent final-readback invocation must agree.
    need(actual_formal_stdout(posted) == actual_formal_stdout(post) == official,
         "ACTUAL_READBACK_DIFFERS_FROM_WAVE27_FORMAL_FINAL")
    order(exact(start, OLD / "START.json")["at"], old_failure["at"], posted["at"], owner["at"], post["at"], fiscal_notice["at"], actual["at"])
    return {"projection": final_ref, "actual": result["actual_recovery_receipt"], "old_failure": failure_ref,
            "actual_post_resume_source": result["actual_post_resume_source"], "recovery_start": start_ref,
            "actual_formal_readback_wait": post_ref}


def transition():
    failure_path = OLD / "FAILURE.json"
    if not os.path.lexists(failure_path):
        return original_transition()
    v2.sealed(v2.FOLLOW_PROGRAM, v2.FOLLOW_SHA)
    start = pin(OLD / "START.json")
    began = exact(start, OLD / "START.json")
    need(type(began["pid"]) is int and began["pid"] > 1 and began["scope"] == v2.O.FISCAL_SCOPE
         and began["next_cross"] == "016_024", "EXACT_COORDINATOR_FISCAL_TO_CROSS_INTENT_REQUIRED")
    recovered(start)
    return start


def cross_after_wave27(lock, fiscal, start):
    cross = original_cross(lock, fiscal, start)
    if not os.path.lexists(OLD / "FAILURE.json"):
        return cross
    receipt = recovered(start)
    result = exact(receipt["actual"], ACTUAL / "RESULT.json")
    need(cross is not None and cross["transition_result"] == receipt["projection"]
         and cross["terminal"] == result["cross_terminal"] and fiscal["formal"] == result["fiscal_formal"],
         "RECOVERY_WRONG_ORIGINAL_CROSS_TERMINAL_OR_FISCAL_CHAIN")
    return cross | {"actual_recovery": receipt}


original_transition = v2.transition
original_cross = v2.cross_after_wave27
v2.transition = transition
v2.cross_after_wave27 = cross_after_wave27
predecessor = v2.predecessor

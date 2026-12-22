"""Wave32 read-only custody gate. A missing member of the chain remains pending."""

from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys

from contract import HERE, LANES, REAL_LOCK, need, pin, read, read_pin


TECH = LANES / "technical/parallel_native_candidate"
AFTER = TECH / "stage_gate_candidate/after_fiscal_candidate"
FISCAL = LANES / "fiscal/wave21/controller_candidate"
FORMAL = FISCAL / "FORMAL_ACCEPTANCE.json"
TECH_IDS = (196163, 196419)
FIELDS = ("path", "device", "inode")


class Pending(RuntimeError):
    pass


def timestamp(value):
    parsed = datetime.fromisoformat(value)
    need(parsed.utcoffset() is not None, "TIMESTAMP_ZONE_REQUIRED")
    return parsed


def zero(value):
    return type(value) is int and value == 0


def require_file(path):
    if not path.is_file():
        raise Pending(f"WAITING_FOR_{path.name}:{path.parent.name}")
    need(path.resolve() == path, "ORIGINAL_RECEIPT_PATH_ALIAS")
    return pin(path)


def exact(reference, path):
    need(require_file(path) == reference, f"ORIGINAL_RECEIPT_PIN_MISMATCH:{path.name}")
    return read_pin(reference)


def inode(row):
    return {key: row[key] for key in FIELDS}


def no_shared_access():
    def audit(event, args):
        need(event not in {"fcntl.flock", "fcntl.lockf"}, "NO_LOCK_ACQUIRE_IN_WAVE32_PREFLIGHT")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(path != REAL_LOCK and path.name != "export.lock", "NO_PRODUCTION_LOCK_OPEN_IN_WAVE32_PREFLIGHT")
    sys.addaudithook(audit)


def technical_waits(lock, fiscal, after=AFTER, tech=TECH):
    wait_ref = require_file(after / "NATIVE_WAIT.json")
    wait = read_pin(wait_ref)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
         "TECHNICAL_ACTUAL_PARENT_FAILED_PRESERVE")
    launch = exact(wait["launch"], after / "NATIVE_LAUNCH.json")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"],
         "TECHNICAL_ACTUAL_PARENT_BINDING")
    need(wait["stderr"] == require_file(after / "native.stderr"), "TECHNICAL_ACTUAL_STDERR_DRIFT")
    result_ref = exact(wait["stdout"], after / "native.stdout")
    result_path = Path(result_ref["path"])
    need(result_path.parent.parent == tech / "attempts" and result_path.name == "NATIVE_RESULT.json",
         "EXACT_CURRENT_TECHNICAL_ATTEMPT")
    result = exact(result_ref, result_path)
    need(result["status"] == "PASS_TWO_ORIGINAL_NATIVE_LANES" and result["own_descriptor_closed"] is True
         and result["formal_credit"] == 0 and result["same_inode"] == lock and result["slot"] == launch["slot"]
         and [row["native"] for row in result["outcomes"]] == list(TECH_IDS),
         "TECHNICAL_DUAL_NATIVE_OUTCOME")

    refs = {}
    for row in result["outcomes"]:
        native_id = row["native"]
        lane = result_path.parent / str(native_id)
        wait_pin = require_file(lane / "WAIT.json")
        lane_wait = read_pin(wait_pin)
        lane_launch = read_pin(require_file(lane / "LAUNCH.json"))
        lane_result = exact(row["result"], lane / "LANE_RESULT.json")
        original = tech / f"2010_03_{native_id}"
        original_B = exact(lane_result["native_check_exit"], original / "native" /
                           f"{native_id}_isolated_check/check.exit.json")
        owner = exact(lane_result["readback"], original / "READBACK.json")
        need(lane_wait == {k: v for k, v in row.items() if k != "result"}
             and lane_wait["source"] == "ACTUAL_PARENT_WAIT" and zero(lane_wait["native_exit"])
             and lane_result["native"] == native_id and inode(lane_result["lease"]) == lock
             and lane_wait["pid"] == lane_launch["pid"] == lane_result["pid"]
             and lane_result["formal_credit"] == 0 and original_B["source"] == "OWN_SUBPROCESS_WAIT"
             and zero(original_B["native_exit"]) and original_B["reason"] is None
             and owner["record"]["native"] == native_id and owner["record"]["keys"] == 79632
             and owner["record"]["samples"] == 0
             and owner["structure_differences"] == owner["numeric_differences"] == 0
             and timestamp(lane_wait["at"]) <= timestamp(wait["at"]),
             f"TECHNICAL_ACTUAL_BRANCH_B_FAILED:{native_id}")
        refs[native_id] = (wait_pin, lane_result["readback"])

    supplement_ref = require_file(after / "SUPPLEMENT_RESULT.json")
    supplement = read_pin(supplement_ref)
    release_ref = require_file(after / "SAME_INODE_RELEASE.json")
    release = read_pin(release_ref)
    need(supplement["status"] == "PASS_BOTH_SUPPLEMENTS" and supplement["formal_credit_delta"] == 0
         and supplement["native_wait"] == wait_ref and supplement["native_result"] == result_ref
         and supplement["same_inode_release"] == release_ref
         and [row["native"] for row in supplement["checks"]] == list(TECH_IDS), "TECHNICAL_EXACT_BOTH_SUPPLEMENTS")
    completed = [release["closed_at"], supplement["at_finished"]]
    for check in supplement["checks"]:
        native_id = check["native"]
        summary = exact(check["summary"], tech / f"2010_03_{native_id}/independent_arithmetic/SUMMARY.json")
        need(zero(check["exit"]) and check["original_wait"] == refs[native_id][0]
             and summary["status"] == "PASS_INDEPENDENT_SUPPLEMENT" and summary["native"] == native_id
             and summary["readback"] == refs[native_id][1]
             and summary["target_comparisons"] == 5292 and not summary["failures"]
             and summary["formal_credit_delta"] == 0
             and timestamp(wait["at"]) <= timestamp(check["started_at"]) <= timestamp(check["checked_at"])
             <= timestamp(supplement["at_finished"]),
             f"TECHNICAL_EXACT_SUPPLEMENT_RESULT:{native_id}")
    need(inode(release) == lock and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True
         and release["native_parent_wait"] == wait_ref and release["native_result"] == result_ref
         and timestamp(fiscal["at"]) <= timestamp(launch["at"]) <= timestamp(wait["at"])
         <= timestamp(release["acquired_at"]) <= timestamp(release["closed_at"]), "TECHNICAL_EXACT_SAME_INODE_RELEASE")
    return dict(native_parent_wait=wait_ref, native_result=result_ref, supplements=supplement_ref,
                same_inode_release=release_ref, technical_closed_at=max(completed, key=timestamp), scopes=list(TECH_IDS))


def original_readback(action):
    """Isolate the original owner-side checks from the monthly module namespace."""
    code = """
import json, os, sys
from pathlib import Path
folder, blocked = map(Path, sys.argv[1:3])
action = sys.argv[3]
def guard(event, args):
    if event in {"fcntl.flock", "fcntl.lockf"}:
        raise ValueError("NO_PRODUCTION_LOCK_ACQUIRE")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path == blocked or args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            raise ValueError("READ_ONLY_FISCAL_PROOF")
sys.addaudithook(guard)
sys.path.insert(0, str(folder))
from follow_fiscal import existing, fiscal_proof, native, prior_inode
try:
    result = fiscal_proof.verify(prior_inode()) if action == "fiscal" else existing()
    print(json.dumps(result, ensure_ascii=False))
except native.Pending as error:
    print(str(error))
    raise SystemExit(75)
"""
    proc = subprocess.run([sys.executable, "-I", "-B", "-c", code, str(AFTER), str(REAL_LOCK), action],
                          cwd=HERE, capture_output=True, text=True, timeout=100, check=False)
    if proc.returncode == 75:
        raise Pending(proc.stdout.strip())
    need(proc.returncode == 0, f"ORIGINAL_{action.upper()}_READBACK " + proc.stderr.strip())
    return json.loads(proc.stdout.strip().splitlines()[-1])


def native_fiscal():
    ref = require_file(FORMAL)
    observed = original_readback("fiscal")
    need(observed["official"] == ref and (observed["official_months"], observed["official_keys"]) == (118, 45401796),
         "EXACT_FISCAL118_SCOPE")
    return observed


def custody():
    fiscal = native_fiscal()
    technical = technical_waits(fiscal["same_inode"], fiscal)
    original = original_readback("technical")
    need(original and original["status"] == "ACTUAL_EXISTING_NATIVE_SUCCESS_REUSED"
         and original["wait"] == technical["native_parent_wait"]
         and original["native_result"] == technical["native_result"],
         "EXACT_TECHNICAL_ORIGINAL_SLOT_AND_LANE_CUSTODY")
    return fiscal, technical


def technical_gate(lock, formal):
    fiscal, technical = custody()
    need(fiscal["official"] == formal and fiscal["same_inode"] == lock, "EXACT_FISCAL118_AND_TECHNICAL_INODE")
    return technical


def validate(case, formal, identities, openers):
    del identities, openers
    fiscal, technical = custody()
    c, _, sources, *_, queue = case
    books = {Path(fiscal["books"][name]["path"]).name: fiscal["books"][name]
             for name in ("index", "progress", "event_book")}
    need(queue["formal_three_books"] == books and queue["fiscal118"] == fiscal["official"] == formal
         and c["shared_lock"] == fiscal["same_inode"]
         and read_pin(sources["custody"]) == {"fiscal": fiscal, "technical": technical},
         "CURRENT_FISCAL118_BOOKS_OR_CUSTODY_DRIFT")
    return dict(formal=formal, index=fiscal["books"]["index"], progress=fiscal["books"]["progress"],
                events=fiscal["books"]["event_book"], wait=fiscal["original"]["wait"],
                proof=fiscal["original"]["verification"], release=fiscal["original"]["release"],
                closed_at=fiscal["original"]["closed_at"], posted_at=fiscal["at"], fiscal_pid=fiscal["original"]["pid"],
                technical_closed_at=technical["technical_closed_at"], technical_handoff=technical)

"""Require actual Wave24 Fiscal124 and Cross16 custody before starting the Wave33 pair."""

import ast
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

from contract import FBOARD, FHOME, FRUN as RUN, HERE, LANES, REAL_LOCK, ROOT, need, pin, read, read_pin


F24 = FHOME.parent
ADOPTION = F24 / "adoption_candidate"
FINAL = ADOPTION / "FINAL_READBACK.json"
FORMAL = ADOPTION / "FORMAL_ACCEPTANCE.json"
CROSS = LANES / "cross26/wave16_frozen_176_184_candidate"
CROSS_SCOPE = "cross26.00.2016.segment.176_184"
FISCAL_SCOPE = "fiscal162.202002.202003"
EXPECTED = {"202002": 391068, "202003": 390096}
FISCAL_AFTER = (124, 47742696)
KEYS, SAMPLES = 781164, 5832
EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
BOOKS = ("阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json")
FACTOR = ROOT / "因子研究与量化选股"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
JOURNAL = FACTOR / "本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
FISCAL_TEMPLATE = CROSS / "predecessors.py"
FISCAL_TEMPLATE_SHA = "92834346512826222fc8268064edc0fa7cab5c3301e73cd673ee0b624eade1f8"
RELEASE = "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
FIELDS = ("path", "device", "inode")


class Pending(RuntimeError):
    pass


def timestamp(value):
    at = datetime.fromisoformat(value)
    need(at.utcoffset() is not None, "WAVE33_TIMEZONE_REQUIRED")
    return at


def zero(value):
    return type(value) is int and value == 0


def inode(row):
    return {key: row[key] for key in FIELDS}


def require_file(path):
    if not path.is_file():
        raise Pending("WAITING_FOR_" + path.name + ":" + path.parent.name)
    need(path.resolve() == path, "ORIGINAL_RECEIPT_PATH_ALIAS")
    return pin(path)


def exact(reference, path):
    need(reference == require_file(path), "ORIGINAL_RECEIPT_PIN_MISMATCH:" + path.name)
    return read_pin(reference)


def no_shared_access():
    def audit(event, args):
        need(event not in {"fcntl.flock", "fcntl.lockf"}, "WAVE33_READ_ONLY_NO_LOCK_ACQUIRE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(path != REAL_LOCK and path.name != "export.lock", "WAVE33_READ_ONLY_NO_SHARED_LOCK_OPEN")
    sys.addaudithook(audit)


def load_fiscal_proof(*, historical=False):
    raw = FISCAL_TEMPLATE.read_bytes()
    need(sha256(raw).hexdigest() == FISCAL_TEMPLATE_SHA, "WAVE33_ORIGINAL_THREE_BOOK_CHECKER_DRIFT")
    text = (raw.decode().replace("WAVE23_FISCAL122_READBACK", "WAVE24_FISCAL124_READBACK")
            .replace("WAVE23", "WAVE24").replace("201912_202001", "202002_202003"))
    wanted = {"exact", "pin_required", "pin_doc", "ordered", "clock", "actual_post", "formal_books", "fiscal_formal"}
    body = [node for node in ast.parse(text).body if isinstance(node, ast.FunctionDef) and node.name in wanted]
    need(len(body) == len(wanted), "WAVE33_ORIGINAL_FORMAL_CHECKER_MISSING")
    shared = globals() | {"Waiting": Pending, "frozen": SimpleNamespace(pin=pin, doc=read_pin,
                  CONTROL=CONTROL, SCOPE="cross26.00.2016")}
    exec(compile(ast.Module(body=body, type_ignores=[]), str(FISCAL_TEMPLATE), "exec"), shared)
    if historical:
        shared["formal_books"] = historical_books
    return shared["fiscal_formal"]


def historical_books(final, native, formal):
    """Keep an issued pair recoverable when its own journal changes the book heads."""
    staged = read_pin(require_file(HERE / "PREDECESSORS.json"))["fiscal"]
    refs = {Path(ref["path"]).name: ref for ref in staged["books"].values()}
    need(final["formal_books"] == refs and refs[BOOKS[2]] == formal["formal_index"]
         and native == staged["original"] and final["formal_event"] == staged["event"],
         "WAVE33_MATCH_STAGED_FISCAL124_HISTORY")
    event_ref = refs[BOOKS[1]]
    path = CONTROL / BOOKS[1]
    need(str(path) == event_ref["path"] and path.resolve() == path, "WAVE33_EXACT_EVENT_BOOK_PATH")
    with path.open("rb") as stream:
        prefix = stream.read(event_ref["bytes"])
    need(sha256(prefix).hexdigest() == event_ref["sha256"] and refs[BOOKS[2]] == pin(CONTROL / BOOKS[2]),
         "WAVE33_FISCAL124_HISTORICAL_PREFIX_OR_INDEX_DRIFT")
    return refs, staged["event"]


def require_close(row, lock, parent, verify, ended, field):
    need(inode(row) == lock and row["source"] == RELEASE and row["acquired"] is row["closed"] is True
         and row["native_parent_wait"] == parent and row[field] == verify
         and timestamp(ended) <= timestamp(row["acquired_at"]) <= timestamp(row["closed_at"]),
         "WAVE33_WRONG_ORIGINAL_SAME_INODE_CLOSE")
    return row["closed_at"]


def observed_cross(stage):
    prior = stage["predecessors"]["Cross16"]
    lock = stage["shared_lock"]
    scope = Path(prior["wait"]["path"]).parent.parent
    need(scope.parent == CROSS and scope.name in ("attempt-001", "attempt-002"),
         "WAVE24_CROSS16_WRONG_ORIGINAL_ATTEMPT")
    board = scope / "continuation_wait"
    wait = exact(prior["wait"], board / "WAIT.json")
    launch = exact(wait["launch"], board / "LAUNCH.json")
    result = exact(prior["result"], scope / "NATIVE_RESULT.json")
    close = exact(prior["release"], board / "SAME_INODE_RELEASE.json")
    need(prior["status"] == "CROSS16_ACTUAL_PARENT_A_B_AND_SAME_INODE_CLOSED"
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
         and launch["scope"] == result["task"] == CROSS_SCOPE
         and result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED"
         and (result["keys"], result["fixed_state_samples"]) == (16640, 13)
         and result["states"] == {"HELD": 16640} and zero(result["formal_credit"])
         and result["native_terminals"] == prior["native_phases"]
         and inode(result["lock_after"]) == lock and set(prior["native_phases"]) == {"compute", "check"}
         and wait["stdout"] == require_file(board / "native.stdout")
         and wait["stderr"] == require_file(board / "native.stderr")
         and read_pin(wait["stdout"]) == result,
         "CROSS16_ORIGINAL_SCOPE_PARENT_WAIT_OR_NATIVE_RESULT_DRIFT")
    for role in ("compute", "check"):
        phase_ref, = prior["native_phases"][role]
        done = exact(phase_ref, scope / "native" / CROSS_SCOPE / f"{role}.exit.json")
        need(done["source"] == "OWN_SUBPROCESS_WAIT" and zero(done["native_exit"]) and done["reason"] is None,
             "CROSS16_ORIGINAL_NATIVE_PHASE_FAILED:" + role)
    closed = require_close(close, lock, prior["wait"], prior["result"], wait["at"], "verification")
    wave23 = stage["predecessors"]["Wave23"]
    final = exact(wave23["final"], LANES / "fiscal/wave23_candidate/adoption_candidate/FINAL_READBACK.json")
    need(final["status"] == "WAVE23_FISCAL122_READBACK" and final["formal_receipt"] == wave23["formal"]
         and timestamp(final["at"]) <= timestamp(launch["at"]) <= timestamp(wait["at"]) <= timestamp(closed)
         and lock == stage["predecessors"]["same_inode"]
         and closed == prior["closed_at"] == stage["predecessors"]["cross_release_at"],
         "CROSS16_AND_WAVE23_CUSTODY_OR_SEQUENCE_CHANGED")
    return prior


def native_wave24():
    wait_ref = require_file(FBOARD / "WAIT.json")
    wait = read_pin(wait_ref)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]) and wait["scope"] == FISCAL_SCOPE,
         "WAVE24_ORIGINAL_NATIVE_PARENT_FAILED_PRESERVE")
    launch = exact(wait["launch"], FBOARD / "LAUNCH.json")
    stage = exact(launch["staged"], FHOME / "STAGING.json")
    order = exact(launch["order"], FHOME / "CONTROLLER_ORDER.json")
    verify = require_file(FHOME / "VERIFICATION.json")
    data = read_pin(verify)
    release = require_file(FBOARD / "SAME_INODE_RELEASE.json")
    terminal_ref = require_file(FBOARD / "NATIVE_TERMINAL_READBACK.json")
    terminal = read_pin(terminal_ref)
    lock = stage["shared_lock"]
    closed = require_close(read_pin(release), lock, wait_ref, verify, wait["at"], "production_verification")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
         and stage["scope"] == terminal["scope"] == data["scope"] == order["scope"] == FISCAL_SCOPE
         and stage["periods"] == list(EXPECTED) and data["staged"] == launch["staged"]
         and data["shared_lock"] == terminal["published_under_same_inode"] == order["shared_lock"] == lock
         and terminal["release"] == release and terminal["production_verification"] == verify
         and terminal["wave24_scope"] == FISCAL_SCOPE and terminal["staging"] == launch["staged"]
         and terminal["order"] == launch["order"]
         and terminal["parent_actual_wait"] == wait_ref and zero(terminal["parent_exit_code"])
         and terminal["keys"] == data["keys"] == KEYS and terminal["fixed_samples"] == data["prespecified_samples"] == SAMPLES
         and data["verification_published_under_shared_flock"] is True and zero(data["prespecified_differences"])
         and {period: value["keys"] for period, value in data["structure"].items()} == EXPECTED
         and set(data["independent_month_reports"]) == set(EXPECTED)
         and all(item["independent_cases"] == 2916 and zero(item["difference_count"])
                 for item in data["independent_month_reports"].values())
         and wait["stdout"] == require_file(FBOARD / "native.stdout") and wait["stderr"] == require_file(FBOARD / "native.stderr")
         and set(data["native"]) == {"compute", "check"} and terminal["native"] == data["native"],
         "WAVE24_NATIVE_STAGE_MEASUREMENTS_OR_LEASE_DRIFT")
    for role, phase in data["native"].items():
        row = exact(phase["wait"], RUN / f"{role}.exit.json")
        need(phase["pid"] == row["pid"] and phase["ppid"] == wait["pid"] and row["source"] == "OWN_SUBPROCESS_WAIT"
             and zero(row["exit_code"]) and zero(phase["exit_code"]), "WAVE24_ORIGINAL_FISCAL_PHASE_FAILED:" + role)
    cross = observed_cross(stage)
    compute, check = (data["native"][role] for role in ("compute", "check"))
    clocks = list(map(timestamp, (cross["closed_at"], launch["at"], compute["started"], compute["exited"],
                                  check["started"], check["exited"], data["at"], wait["at"], closed)))
    need(clocks == sorted(clocks), "WAVE24_DID_NOT_START_AFTER_CROSS16_RELEASE")
    return {"wait": wait_ref, "launch": wait["launch"], "release": release, "verification": verify,
            "terminal": terminal_ref, "closed_at": closed, "lock": lock, "pid": wait["pid"],
            "staging": launch["staged"], "native": data["native"]}, cross


def process_identity(pid):
    # Inspect the completed fiscal process without loading its scheduler modules
    # into the interpreter that will load the sealed daily/monthly runtime.
    source = FACTOR / "本地自动流水线_2026-12-03/scheduler_v2"
    code = ("import json, sys; sys.path.insert(0, sys.argv[1]); "
            "from processes import process_identity; print(json.dumps(process_identity(int(sys.argv[2]))))")
    result = subprocess.run([sys.executable, "-I", "-B", "-c", code, str(source), str(pid)],
                            capture_output=True, text=True, timeout=10, check=False)
    need(result.returncode == 0, "WAVE33_FISCAL_PROCESS_IDENTITY_PROBE_FAILED:" + result.stderr)
    identity = json.loads(result.stdout)
    return tuple(identity) if identity is not None else None


def custody(*, historical=False):
    if not FINAL.is_file():
        wait = FBOARD / "WAIT.json"
        if wait.is_file():
            row = read_pin(pin(wait))
            need(row["source"] == "ACTUAL_PARENT_WAIT" and zero(row["native_exit"]),
                 "WAVE24_ORIGINAL_NATIVE_PARENT_FAILED_PRESERVE")
        raise Pending("WAITING_FOR_WAVE24_ACTUAL_FORMAL124_FINAL_READBACK")
    native, prior = native_wave24()
    formal = load_fiscal_proof(historical=historical)(native, process_identity)
    books = formal["formal_books"]
    fiscal = {"official": formal["formal"], "final": formal["final"], "post_wait": formal["actual_formal_wait"],
              "same_inode": native["lock"], "at": formal["coordinator_start_after"],
              "official_months": FISCAL_AFTER[0], "official_keys": FISCAL_AFTER[1],
              "books": {"index": books[BOOKS[2]], "progress": books[BOOKS[0]], "event_book": books[BOOKS[1]]},
              "event": formal["formal_event"], "original": native}
    return fiscal, prior


def cross_gate(lock, formal, *, historical=False):
    fiscal, cross = custody(historical=historical)
    need(fiscal["official"] == formal and fiscal["same_inode"] == lock, "WAVE33_REQUIRES_EXACT_FISCAL124_AND_CROSS16")
    return cross | {"cross_closed_at": cross["closed_at"]}


def validate(case, formal, identities, openers):
    del identities, openers
    fiscal, cross = custody()
    cross = cross | {"cross_closed_at": cross["closed_at"]}
    c, _, sources, *_, queue = case
    books = {Path(ref["path"]).name: ref for ref in fiscal["books"].values()}
    need(c["shared_lock"] == fiscal["same_inode"] and queue["fiscal124"] == fiscal["official"] == formal
         and queue["formal_three_books"] == books
         and read_pin(sources["custody"]) == {"fiscal": fiscal, "cross": cross},
         "WAVE33_CURRENT_FISCAL124_THREE_BOOKS_OR_PREDECESSOR_DRIFT")
    return dict(formal=formal, index=fiscal["books"]["index"], progress=fiscal["books"]["progress"],
                events=fiscal["books"]["event_book"], wait=fiscal["original"]["wait"],
                proof=fiscal["original"]["verification"], release=fiscal["original"]["release"],
                closed_at=fiscal["original"]["closed_at"], posted_at=fiscal["at"], fiscal_pid=fiscal["original"]["pid"],
                cross_closed_at=cross["closed_at"], cross26_handoff=cross)

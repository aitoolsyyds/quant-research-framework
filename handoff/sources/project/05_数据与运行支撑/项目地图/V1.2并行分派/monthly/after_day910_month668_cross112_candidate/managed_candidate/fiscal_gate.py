"""Admit only the actual Wave33 Fiscal142 and original completed Cross112."""
from datetime import datetime
import os
from pathlib import Path
import sys
from types import SimpleNamespace

from contract import DEFAULT_READBACK, HERE, REAL_LOCK, WAVE, load, lock_stat, need, pin, pinned, preview_inputs, read_pin

UPSTREAM = WAVE / "custody.py"
UPSTREAM_SHA = "e272819bb2aad0b3aeb11e8733474a6a78d794a072c0ab3b6d319d2b825536e6"
JOINT_SHA = "63ff4c54ba721e5190379a8598419fbe2fbf88be05ef26a1ade17ba854ed58a3"
STAGE = HERE / "PREDECESSORS.json"


class Pending(ValueError):
    pass


def timestamp(value):
    dt = datetime.fromisoformat(value)
    need(dt.utcoffset() is not None, "ORIGINAL_AWARE_CLOCK_REQUIRED")
    return dt


def zero(value):
    return type(value) is int and value == 0


def source(gate_sha=None):
    previous = sys.modules.pop("preflight", None)
    paths = sys.path[:]
    try:
        upstream = load("_exact_day09_month36_custody", Path(pinned(UPSTREAM, UPSTREAM_SHA)["path"]))
    finally:
        sys.path[:] = paths
        if previous is None:
            sys.modules.pop("preflight", None)
        else:
            sys.modules["preflight"] = previous
    gate_pin = pinned(upstream.CROSS / "gate.py", gate_sha or upstream.GATE_SHA)
    gate = upstream.load(Path(gate_pin["path"]), gate_pin["sha256"], "_day09_month36_exact_cross112")
    return upstream, gate, gate_pin


def axes(books, progress_name):
    progress = read_pin(books[progress_name])
    fiscal = progress["FISCAL162_formal_axis_current"]
    need((len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == (142, 55_629_828)
         and fiscal["accepted_periods"][-2:] == ["202109", "202110"], "EXACT_142_FISCAL_PROGRESS_REQUIRED")
    for lane, expected in (("OTHER39_daily6_formal_axis_current", (910, 54_333_654)),
                           ("MONTH61_formal_axis_current", (668, 19_224_333))):
        row = progress[lane]
        need((row["accepted_bucket_years"], row["accepted_keys"]) == expected,
             "EXACT_910_668_AXES_REQUIRED:" + lane)


def custody(*, historical=False, gate_sha=None, cross_path=None, cross_sha=None, queue_directory=None):
    staged = None
    if queue_directory is None and STAGE.is_file():
        staged = read_pin(pin(STAGE))
        gate_sha = staged["cross_gate"]["sha256"]
        cross_review = staged["cross_if_preceded"]["independent_readback"]
        cross_path, cross_sha = Path(cross_review["path"]), cross_review["sha256"]
        queue_directory = Path(staged["queue_directory"])
    upstream, cross_gate, gate_ref = source(gate_sha)
    original = cross_gate.OLD
    check_gate = SimpleNamespace(**(vars(original) | {"SEGMENT": cross_gate.SEGMENT}))
    cross_receipts = upstream.terminal_reader(original.sealed)
    joint = pinned(upstream.FINAL, JOINT_SHA)
    day_month = read_pin(joint)
    inode = lock_stat(REAL_LOCK)
    if historical:
        need(staged is not None and staged["shared_lock"] == inode and staged["previous_pair"] == joint
             and staged["cross_gate"] == gate_ref, "ACTUAL_STAGED_PAIR_AND_INODE_REQUIRED")
        prior = staged["fiscal"]
        final = read_pin(prior["final"])
        need(Path(prior["final"]["path"]) == cross_gate.FISCAL_FINAL and final["status"] == "WAVE33_FISCAL142_READBACK"
             and final["same_inode_release"] == prior["release"]
             and final["formal_books"] == prior["books"] == staged["books"]
             and final["native_wait"] == prior["actual_native_wait"], "STAGED_FISCAL142_EVIDENCE_CHANGED")
        frozen_fiscal = {"formal": prior["final"], "same_inode_release": prior["release"], "formal_at": prior["formal_at"]}
        cross, code = cross_receipts(check_gate, frozen_fiscal, inode, cross_path, cross_sha)
        need(code == 0 and cross == staged["cross_if_preceded"], "STAGED_EXACT_CROSS112_CHANGED")
        return staged

    books = {name: pin(Path(ref["path"])) for name, ref in day_month["formal_books"].items()}
    fiscal, matched_inode, current, _ = upstream.actual_fiscal(books, joint, cross_gate, original)
    if fiscal is None:
        raise Pending("WAIT_ACTUAL_FISCAL142_PARENT_A_B_RELEASE_AND_FORMAL")
    need(current["current_books_at_admission"] == day_month["formal_books"] and matched_inode == inode,
         "WAVE33_BASELINE_OR_ORIGINAL_INODE_CHANGED")
    axes(books, original.C.PROGRESS)
    cross, code = cross_receipts(check_gate, fiscal, inode, cross_path, cross_sha)
    if code != 0:
        raise Pending("WAIT_ACTUAL_CROSS112_PARENT_A_B_AND_SAME_INODE_RELEASE" if "missing" in cross else
                      "WAIT_ORIGINAL_CONTROLLER_INDEPENDENT_CROSS112_READBACK")

    directory = queue_directory if queue_directory else DEFAULT_READBACK
    refs, _, _, queue = preview_inputs(directory)
    need(queue["formal_three_books"] == day_month["formal_books"],
         "QUEUE_SCOPE_MUST_BE_ACTUAL_140_910_668_BASELINE")
    final = read_pin(fiscal["formal"])
    actual = read_pin(fiscal["native_terminal"])
    ready = {"final": fiscal["formal"], "actual_native": fiscal["native_terminal"],
             "actual_native_wait": fiscal["actual_parent"], "proof": actual["production_verification"],
             "release": fiscal["same_inode_release"], "books": books, "formal_at": final["at"],
             "closed_at": fiscal["released_at"], "pid": current["original_parent_pid"]}
    return {"fiscal": ready, "previous_pair": joint, "cross_gate": gate_ref, "cross_if_preceded": cross,
            "shared_lock": inode, "books": books, "queue_baseline_books": day_month["formal_books"],
            "proof": ready["proof"], "closed_at": ready["closed_at"], "posted_at": ready["formal_at"],
            "last_predecessor_released_at": cross["closed_at"], "pid": ready["pid"], "queue_directory": str(directory),
            "previews": refs}


def handoff(live):
    return live["fiscal"] | {"cross_if_preceded": live["cross_if_preceded"],
                             "last_predecessor_released_at": live["last_predecessor_released_at"]}


def fiscal_gate(lock, formal, *, sealed=False):
    live = custody(historical=sealed)
    need(live["shared_lock"] == lock and live["fiscal"]["final"] == formal,
         "EXACT_WAVE33_FORMAL142_AND_CROSS112_RELEASE_REQUIRED")
    return handoff(live)


def validate(case, formal, identities, openers):
    c, _, sources, *_, queue = case
    live = custody()
    prior = live["fiscal"]
    need(not set(openers) - {os.getpid()}, "SHARED_PRODUCTION_INODE_NOT_IDLE")
    need(c["shared_lock"] == live["shared_lock"] and queue["fiscal142"] == prior["final"] == formal
         and queue["formal_three_books"] == live["books"] and read_pin(sources["custody"]) == live,
         "EXACT_LIVE_DAY09_MONTH36_STAGE_AND_BOOKS_REQUIRED")
    wait = read_pin(prior["actual_native_wait"])
    launch = read_pin(wait["launch"])
    need(identities(wait["pid"]) != tuple(launch["identity"]), "WAVE33_NATIVE_PARENT_STILL_LIVE")
    books = live["books"]
    _, cross_gate, _ = source(live["cross_gate"]["sha256"])
    book = cross_gate.OLD.C
    return {"formal": formal, "index": books[book.INDEX], "progress": books[book.PROGRESS],
            "events": books[book.EVENTS], "wait": prior["actual_native_wait"], "proof": live["proof"],
            "release": live["cross_if_preceded"]["same_inode_release"], "closed_at": live["closed_at"],
            "posted_at": live["posted_at"], "fiscal_pid": live["pid"], "last_predecessor_released_at": live["last_predecessor_released_at"],
            "wave33_handoff": handoff(live)}


def guard(event, args):
    if event == "subprocess.Popen":
        argv = list(args[1])
        need(argv in (["lsof", "-nP", "-t", "--", str(REAL_LOCK)], ["lsof", "-nP", "-Fp", str(REAL_LOCK)]),
             "PREVIEW_CAN_ONLY_OBSERVE_SHARED_INODE")
    if event.startswith(("fcntl.", "socket.")) or event in {"os.remove", "os.rename", "os.link", "os.mkdir"}:
        raise PermissionError("NO_PRODUCTION_EFFECT_IN_PAIR_PREVIEW")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0]))
        need(path.suffix.lower() not in {".lock", ".parquet", ".npz", ".npy", ".gz", ".zip", ".csv", ".arrow",
                                         ".feather", ".zst", ".sqlite", ".db"}
             and not args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR),
             "PAIR_PREVIEW_METADATA_ONLY:" + path.name)

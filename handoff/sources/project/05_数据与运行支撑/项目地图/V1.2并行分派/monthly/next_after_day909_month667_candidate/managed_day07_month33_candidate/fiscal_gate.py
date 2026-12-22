"""Admit only the actual Wave32 Fiscal140 and independent Cross096 handoff."""
from datetime import datetime
import os
from pathlib import Path

from contract import HERE, REAL_LOCK, WAVE, load, lock_stat, need, pin, pinned, preview_inputs, read_pin

UPSTREAM = WAVE / "custody.py"
UPSTREAM_SHA = "4251a395de72ded20d567dfda8fd972bacbc24240e07bac9ce0de74a83d10ece"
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
    upstream = load("_exact_fiscal140_cross096_custody", Path(pinned(UPSTREAM, UPSTREAM_SHA)["path"]))
    gate_pin = pinned(upstream.CROSS / "gate.py", gate_sha or upstream.GATE_SHA)
    gate = upstream.load(Path(gate_pin["path"]), gate_pin["sha256"], "_day07_month33_original_cross096")
    return upstream, gate, gate_pin


def axes(books, progress_name):
    progress = read_pin(books[progress_name])
    fiscal = progress["FISCAL162_formal_axis_current"]
    need((len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == (140, 54_624_132)
         and fiscal["accepted_periods"][-2:] == ["202107", "202108"],
         "EXACT_140_FISCAL_PROGRESS_REQUIRED")
    for lane, expected in (("OTHER39_daily6_formal_axis_current", (909, 54_272_544)),
                           ("MONTH61_formal_axis_current", (667, 19_200_299))):
        row = progress[lane]
        need((row["accepted_bucket_years"], row["accepted_keys"]) == expected,
             "EXACT_909_667_AXES_REQUIRED:" + lane)


def custody(*, historical=False, gate_sha=None, cross_path=None, cross_sha=None, queue_directory=None):
    staged = None
    if queue_directory is None and STAGE.is_file():
        staged = read_pin(pin(STAGE))
        gate_sha = staged["cross_gate"]["sha256"]
        cross_review = staged["cross_if_preceded"]["independent_readback"]
        cross_path, cross_sha = Path(cross_review["path"]), cross_review["sha256"]
        queue_directory = Path(staged["queue_directory"])
    upstream, gate, gate_ref = source(gate_sha)
    joint_pin = pinned(upstream.FINAL, "0abff7ff4402d0228d8a6705b5646fcc68569b888f6f2179e4728735af5d91e2")
    joint = read_pin(joint_pin)
    inode = lock_stat(REAL_LOCK)
    if historical:
        need(staged is not None and staged["shared_lock"] == inode and staged["previous_pair"] == joint_pin
             and staged["cross_gate"] == gate_ref, "ACTUAL_STAGED_PAIR_AND_INODE_REQUIRED")
        prior = staged["fiscal"]
        final = read_pin(prior["final"])
        need(Path(prior["final"]["path"]) == gate.FISCAL_FINAL and final["status"] == "WAVE32_FISCAL140_READBACK"
             and final["same_inode_release"] == prior["release"]
             and final["formal_books"] == prior["books"] == staged["books"]
             and final["native_wait"] == prior["actual_native_wait"], "STAGED_FISCAL140_EVIDENCE_CHANGED")
        exact_fiscal = {"formal": prior["final"], "same_inode_release": prior["release"], "formal_at": prior["formal_at"]}
        actual_cross, code = upstream.cross_receipts(gate, exact_fiscal, inode, cross_path, cross_sha)
        need(code == 0 and actual_cross == staged["cross_if_preceded"], "STAGED_EXACT_CROSS096_CHANGED")
        return staged

    books = {name: pin(Path(ref["path"])) for name, ref in joint["formal_books"].items()}
    fiscal, actual_inode, current, _ = upstream.fiscal_receipts(gate, books)
    if fiscal is None:
        raise Pending("WAIT_ACTUAL_WAVE32_FORMAL140_AND_SAME_INODE_RELEASE")
    need(current["baseline_books"] == joint["formal_books"] and actual_inode == inode,
         "WAVE32_BASELINE_OR_ORIGINAL_INODE_CHANGED")
    axes(books, gate.C.PROGRESS)
    cross, code = upstream.cross_receipts(gate, fiscal, inode, cross_path, cross_sha)
    if code != 0:
        raise Pending("WAIT_ACTUAL_CROSS096_PARENT_A_B_AND_SAME_INODE_RELEASE" if "missing" in cross else
                      "WAIT_ACTUAL_CONTROLLER_INDEPENDENT_CROSS096_READBACK")
    if queue_directory is None:
        raise Pending("WAIT_FRESH_QUEUE_SCAN_AND_SCOPE_PROOFS_AFTER_FORMAL140")
    refs, _, _, queue = preview_inputs(queue_directory)
    need(queue["formal_three_books"] == books, "FRESH_QUEUE_SCAN_MUST_BE_ON_ACTUAL_140_909_667")
    final = read_pin(fiscal["formal"])
    native = read_pin(fiscal["native_terminal"])
    ready = {"final": fiscal["formal"], "actual_native": fiscal["native_terminal"],
             "actual_native_wait": fiscal["actual_parent"], "proof": native["production_verification"],
             "release": fiscal["same_inode_release"], "books": books, "formal_at": final["at"],
             "closed_at": fiscal["released_at"], "pid": current["parent_pid"]}
    live = {"fiscal": ready, "previous_pair": joint_pin, "cross_gate": gate_ref, "cross_if_preceded": cross,
            "shared_lock": inode, "books": books, "proof": ready["proof"], "closed_at": ready["closed_at"],
            "posted_at": ready["formal_at"], "last_predecessor_released_at": cross["closed_at"], "pid": ready["pid"],
            "queue_directory": str(queue_directory), "previews": refs}
    return live


def handoff(live):
    return live["fiscal"] | {"cross_if_preceded": live["cross_if_preceded"],
                             "last_predecessor_released_at": live["last_predecessor_released_at"]}


def fiscal_gate(lock, formal, *, sealed=False):
    live = custody(historical=sealed)
    need(live["shared_lock"] == lock and live["fiscal"]["final"] == formal,
         "EXACT_WAVE32_FORMAL140_AND_CROSS096_RELEASE_REQUIRED")
    return handoff(live)


def validate(case, formal, identities, openers):
    c, _, sources, *_, queue = case
    live = custody()
    prior = live["fiscal"]
    need(not set(openers) - {os.getpid()}, "SHARED_PRODUCTION_INODE_NOT_IDLE")
    need(c["shared_lock"] == live["shared_lock"] and queue["fiscal140"] == prior["final"] == formal
         and queue["formal_three_books"] == live["books"] and read_pin(sources["custody"]) == live,
         "EXACT_LIVE_DAY07_MONTH33_STAGE_AND_BOOKS_REQUIRED")
    wait = read_pin(prior["actual_native_wait"])
    launch = read_pin(wait["launch"])
    need(identities(wait["pid"]) != tuple(launch["identity"]), "WAVE32_NATIVE_PARENT_STILL_LIVE")
    books = live["books"]
    _, gate, _ = source(live["cross_gate"]["sha256"])
    return {"formal": formal, "index": books[gate.C.INDEX], "progress": books[gate.C.PROGRESS],
            "events": books[gate.C.EVENTS], "wait": prior["actual_native_wait"], "proof": live["proof"],
            "release": live["cross_if_preceded"]["same_inode_release"],
            "closed_at": live["closed_at"], "posted_at": live["posted_at"], "fiscal_pid": live["pid"],
            "last_predecessor_released_at": live["last_predecessor_released_at"], "wave32_handoff": handoff(live)}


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

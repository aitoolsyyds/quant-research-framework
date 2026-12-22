"""Verify actual Wave31 and Cross080 predecessors without opening the shared inode."""
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys

from contract import FHOME, HERE, LANES, REAL_LOCK, WAVE, load, lock_stat, need, pin, pinned, read_pin

PREVIEW = WAVE / "preflight.py"
PREVIEW_SHA = "4dfd661d13a9bdc5039ed25bcaebd37416fc036debd72cac74d3ebc681cee0e8"
FISCAL_FINAL = FHOME.parents[1] / "adoption_candidate/FINAL_READBACK.json"
FISCAL_SHA = "614d17b0d5c22c807d7fc431d16529f207d038251f1644808df57ed81a6a6157"
CROSS = LANES / "cross26/wave22_2017_00_080_088_readonly_candidate/managed_candidate"
INDEPENDENT = CROSS / "controller_after_fiscal138_001/INDEPENDENT_TERMINAL_READBACK_V2.json"
INDEPENDENT_SHA = "868fcf46e81dfd5e3c0ae5d1442ed6c1d0a0db1dc1bad2d235a46430867fe7b2"
PATHS = {key: CROSS / "attempt-001" / filename for key, filename in
         (("parent_wait", "WAIT.json"), ("terminal", "NATIVE_TERMINAL_READBACK.json"), ("release", "SAME_INODE_RELEASE.json"))}


class Pending(ValueError):
    pass


def timestamp(value):
    dt = datetime.fromisoformat(value)
    need(dt.utcoffset() is not None, "ORIGINAL_AWARE_CLOCK_REQUIRED")
    return dt


def zero(value):
    return type(value) is int and value == 0


def source():
    return load("_actual_day06_month31_preflight", Path(pinned(PREVIEW, PREVIEW_SHA)["path"]))


def actual_cross(verifier, fiscal):
    if PATHS["parent_wait"].is_file():
        wait = read_pin(pin(PATHS["parent_wait"]))
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
             and (wait["scope"], wait["segment"]) == ("cross26.00.2017", "080_088"),
             "EXACT_CROSS080_NONZERO_OR_FOREIGN_PARENT_PRESERVE")
    if not all(path.is_file() for path in PATHS.values()):
        raise Pending("WAIT_ACTUAL_CROSS080_PARENT_A_B_AND_SAME_INODE_RELEASE")
    if not INDEPENDENT.is_file():
        raise Pending("WAIT_INDEPENDENT_ORIGINAL_CROSS080_TERMINAL_READBACK")
    proof, code = verifier.cross_receipts(fiscal, PATHS, INDEPENDENT, INDEPENDENT_SHA)
    need(code == 0, "ACTUAL_CROSS080_INDEPENDENT_REQUIRED")
    closure = read_pin(proof["release"])
    return proof | {"closed_at": closure["closed_at"]}


def custody(*, historical=False):
    if not FISCAL_FINAL.is_file():
        raise Pending("WAIT_ACTUAL_WAVE31_FORMAL138")
    ref = pinned(FISCAL_FINAL, FISCAL_SHA)
    final = read_pin(ref)
    verifier = source()
    v = verifier.V
    c = verifier.C
    inode = lock_stat(REAL_LOCK)
    need(final["status"] == "WAVE31_FISCAL138_READBACK" and final["scope"] == "fiscal162.202105.202106",
         "EXACT_OFFICIAL_WAVE31_SCOPE")
    if historical:
        stage = read_pin(pin(HERE / "PREDECESSORS.json"))
        fiscal = stage["fiscal"]
        need(fiscal["final"] == ref and stage["shared_lock"] == inode
             and fiscal["books"] == final["formal_books"], "STAGED_OFFICIAL_FISCAL138_MOVED")
        cross = actual_cross(verifier, {"formal": ref, "same_inode_release": final["same_inode_release"],
                                       "formal_at": final["at"]})
        need(cross == stage["cross_if_preceded"], "STAGED_EXACT_CROSS080_MOVED")
        return stage
    joint_path = verifier.FORMAL
    joint_ref = pinned(joint_path, verifier.FORMAL_SHA)
    joint = read_pin(joint_ref)
    stage_path = FHOME / "STAGING.json"
    native = read_pin(pinned(stage_path, v.STAGE_SHA))
    track = native["predecessors"]["cross064"]
    fifth = {"native_terminal": track["terminal"], "same_inode_release": track["release"]}
    prior_day_month = {"formal": joint_ref, "formal_books": joint["formal_books"], "earliest_start": joint["at"]}
    running = v.retry003(joint["formal_books"], inode, prior_day_month, fifth)
    verified, native_rc = v.final_custody(inode, prior_day_month, fifth, running)
    need(native_rc == 0 and verified["formal"] == ref and verified["books"] == final["formal_books"],
         "EXACT_REAL_WAVE31_NATIVE_AND_OFFICIAL_POST_REQUIRED")
    cross = actual_cross(verifier, verified)
    books = {name: pin(c.CONTROL / name) for name in c.BOOK_NAMES}
    state = read_pin(books[c.PROGRESS])
    need(books == verified["books"] and all((state[lane]["accepted_bucket_years"], state[lane]["accepted_keys"]) == tuple(count)
         for lane, count in c.AFTER.items()) and lock_stat(REAL_LOCK) == inode,
         "EXACT_CURRENT_138_908_666_AND_ORIGINAL_INODE_REQUIRED")
    fiscal = dict(final=ref, actual_native=final["native_readback"], actual_native_wait=final["native_wait"],
                  proof=read_pin(final["native_readback"])["production_verification"], release=final["same_inode_release"],
                  books=books, formal_at=final["at"], closed_at=verified["released_at"], pid=running["parent_pid"])
    return {"fiscal": fiscal, "previous_pair": joint_ref, "cross_if_preceded": cross, "shared_lock": inode,
            "books": books, "proof": fiscal["proof"], "closed_at": fiscal["closed_at"], "posted_at": fiscal["formal_at"],
            "last_predecessor_released_at": cross["closed_at"], "pid": fiscal["pid"]}


def handoff(live):
    return live["fiscal"] | {"cross_if_preceded": live["cross_if_preceded"],
                             "last_predecessor_released_at": live["last_predecessor_released_at"]}


def fiscal_gate(lock, formal, *, sealed=False):
    live = custody(historical=sealed)
    need(live["shared_lock"] == lock and live["fiscal"]["final"] == formal,
         "EXACT_WAVE31_FORMAL138_AND_CROSS080_RELEASE_REQUIRED")
    return handoff(live)


def validate(case, formal, identities, openers):
    c0, _, sources, *_, queue = case
    live = custody()
    prior = live["fiscal"]
    need(not set(openers) - {os.getpid()}, "SHARED_PRODUCTION_INODE_NOT_IDLE")
    need(c0["shared_lock"] == live["shared_lock"] and queue["fiscal138"] == prior["final"] == formal
         and queue["formal_three_books"] == live["books"] and read_pin(sources["custody"]) == live,
         "EXACT_LIVE_DAY06_MONTH31_STAGE_AND_BOOKS_REQUIRED")
    wait = read_pin(prior["actual_native_wait"])
    launch = read_pin(wait["launch"])
    need(identities(wait["pid"]) != tuple(launch["identity"]), "WAVE31_NATIVE_PARENT_STILL_LIVE")
    c = source().C
    return {"formal": formal, "index": live["books"][c.INDEX], "progress": live["books"][c.PROGRESS],
            "events": live["books"][c.EVENTS], "wait": prior["actual_native_wait"], "proof": live["proof"],
            "release": live["cross_if_preceded"]["release"], "closed_at": live["closed_at"], "posted_at": live["posted_at"],
            "fiscal_pid": live["pid"], "last_predecessor_released_at": live["last_predecessor_released_at"],
            "wave31_handoff": handoff(live)}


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

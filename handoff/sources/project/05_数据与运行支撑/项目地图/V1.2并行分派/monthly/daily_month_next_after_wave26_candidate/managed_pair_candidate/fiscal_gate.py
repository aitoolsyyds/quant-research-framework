"""Admit only the actual Wave26 A/B, successful formal writer and original release."""
from datetime import datetime
import json
import os
from pathlib import Path
from types import SimpleNamespace
import sys

from contract import HERE, LANES, REAL_LOCK, ROOT, checked, lock_stat, need, pin, read, read_pin

sys.path.insert(0, str(HERE.parent))
from pair_handoff import A26, BOARD, EVENTS, BOOK, FISCAL, OLD_AXES, fiscal128
from preflight import FINAL as WAVE33_FINAL

CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
INDEX = "自动财报162阶段验收索引_v1.json"
NAMES = (BOOK, EVENTS, INDEX)
JOURNAL = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
OPS = SimpleNamespace(read=read, checked=checked, pin=pin)


class Pending(ValueError):
    pass


def timestamp(value):
    t = datetime.fromisoformat(value)
    need(t.utcoffset() is not None, "FORMAL_RECEIPT_CLOCK_MUST_HAVE_TIMEZONE")
    return t


def zero(value):
    return type(value) is int and value == 0


def no_shared_access():
    def audit(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
            raise PermissionError("READONLY_NO_NETWORK_OR_LOCK_ACCESS")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        need(path.suffix != ".lock", "NO_LOCK_OPEN_IN_PREVIEW")
        if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
            need(path.is_relative_to(HERE) or path == Path(os.devnull), "NO_SHARED_WRITE_IN_PREVIEW")
        need(path.suffix not in {".parquet", ".npy", ".npz", ".gz", ".zst", ".zip", ".arrow", ".feather"},
             "NO_LICENSED_PAYLOAD_BODY_OPEN_IN_PREVIEW")
    sys.addaudithook(audit)


def current_books():
    if (JOURNAL / "active.json").exists():
        raise Pending("FORMAL_SHARED_JOURNAL_BUSY")
    refs = {name: pin(CONTROL / name) for name in NAMES}
    raw = {name: checked(ref).read_bytes() for name, ref in refs.items()}
    need(refs == {name: pin(CONTROL / name) for name in NAMES}
         and not (JOURNAL / "active.json").exists(), "FORMAL_SHARED_BOOKS_CHANGED_DURING_READ")
    axis = json.loads(raw[BOOK])
    need({name: [axis[name]["accepted_bucket_years"], axis[name]["accepted_keys"]] for name in OLD_AXES}
         == OLD_AXES, "CURRENT_WAVE33_DAILY_MONTHLY_AXES_NOT_EXACTLY_903_661")
    return {"raw": raw}, refs


def historical_pair(snapshot):
    ref = pin(WAVE33_FINAL)
    previous = read_pin(ref)
    events = [json.loads(line) for line in snapshot["raw"][EVENTS].splitlines()]
    need(previous["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and previous["repeat_added"] == 0 and previous["counts"] == OLD_AXES
         and previous["scope"] == ["other39-daily6.00.2024", "month61.43.2017"]
         and all(events.count(event) == 1 for event in previous["formal_events"]),
         "WAVE33_HISTORICAL_PAIR_ONLY")
    return previous, ref


def wave26_contract(handoff, final, native, wait, release, lock):
    need(handoff["status"] == "ACTUAL_WAVE26_FORMAL128_AND_RELEASE_OBSERVED"
         and handoff["counts"] == [128, 49305672] and final["scope"] == native["scope"] == wait["scope"] == FISCAL
         and final["status"] == "WAVE26_FISCAL128_READBACK"
         and final["post_wait"] == handoff["post_wait"] and final["native_readback"] == handoff["actual_native"]
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and native["parent_actual_wait"] == release["native_parent_wait"] == handoff["actual_native_wait"]
         and final["same_inode_release"] == native["release"] == handoff["same_inode_release"]
         and native["published_under_same_inode"] == {k: release[k] for k in lock} == lock
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True,
         "EXACT_ACTUAL_FISCAL128_AND_SAME_INODE_REQUIRED")
    need(timestamp(wait["at"]) <= timestamp(release["acquired_at"]) <= timestamp(release["closed_at"])
         <= timestamp(final["at"]), "FISCAL128_CLOSE_AND_FORMAL_WAIT_ORDER_DRIFT")


def custody():
    state, books = current_books()
    wave33, wave33_ref = historical_pair(state)
    lock = lock_stat(REAL_LOCK)
    official = fiscal128(OPS, state, wave33, lock)
    if official["status"].startswith("WAIT_"):
        raise Pending(official["status"])
    final = read_pin(official["final"])
    native = read_pin(official["actual_native"])
    wait = read_pin(official["actual_native_wait"])
    release = read_pin(official["same_inode_release"])
    wave26_contract(official, final, native, wait, release, lock)
    need(current_books()[1] == books and lock_stat(REAL_LOCK) == lock,
         "REVALIDATE_FISCAL128_BOOKS_AND_INODE_MOVED")
    return {"fiscal": official, "wave33": wave33_ref, "shared_lock": lock, "books": books,
            "proof": native["production_verification"], "closed_at": release["closed_at"],
            "posted_at": final["at"], "pid": wait["pid"]}


def fiscal_gate(lock, formal):
    live = custody()
    need(live["shared_lock"] == lock and live["fiscal"]["final"] == formal
         and Path(formal["path"]) == A26 / "FINAL_READBACK.json", "PAIR_REQUIRES_ACTUAL_FISCAL128_FINAL")
    return live["fiscal"] | {"fiscal128_closed_at": live["closed_at"]}


def validate(case, formal, identities, openers):
    c, _, sources, *_, queue = case
    live = custody()
    wave = live["fiscal"]
    need(not set(openers) - {os.getpid()}, "SHARED_PRODUCTION_INODE_HELD_BY_UNRELATED_PROCESS")
    need(c["shared_lock"] == live["shared_lock"] and queue["fiscal128"] == wave["final"] == formal
         and queue["formal_three_books"] == live["books"] and read_pin(sources["custody"]) == live,
         "FISCAL128_CURRENT_BOOKS_OR_ACTUAL_CUSTODY_NO_LONGER_MATCH_STAGE")
    original_wait = read_pin(wave["actual_native_wait"])
    orig_launch = read_pin(original_wait["launch"])
    need(identities(original_wait["pid"]) != tuple(orig_launch["identity"]), "FISCAL128_NATIVE_PARENT_STILL_LIVE")
    return {"formal": formal, "index": live["books"][INDEX], "progress": live["books"][BOOK],
            "events": live["books"][EVENTS], "wait": wave["actual_native_wait"], "proof": live["proof"],
            "release": wave["same_inode_release"], "closed_at": live["closed_at"], "posted_at": live["posted_at"],
            "fiscal_pid": live["pid"], "fiscal128_closed_at": live["closed_at"],
            "wave26_handoff": wave | {"fiscal128_closed_at": live["closed_at"]}}

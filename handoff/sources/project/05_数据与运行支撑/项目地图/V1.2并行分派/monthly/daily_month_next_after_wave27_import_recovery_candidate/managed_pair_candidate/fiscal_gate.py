"""Bind fiscal Wave27 plus any actual intervening Cross16/24 on the same inode."""
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sys

from contract import HERE, LANES, REAL_LOCK, ROOT, checked, lock_stat, need, pin, read_pin

CROSS = LANES / "cross26/wave18_2017_00_016_024_after_fiscal_candidate"
CROSS_BOARD = CROSS / "attempt-001"
CROSS_PREFLIGHT_SHA = "ce0018ad9c54b0e05e4d98658df2f7e575f3bb75e0762a661406c15961876e0e"
CROSS_MANAGED_SHA = "092fd269b580a7e452960d4ced6658b20b46340dff25cffae6605e782bbf7366"
FISCAL_HOME = LANES / "fiscal/wave27_next_frozen_candidate"
FISCAL_FINAL = FISCAL_HOME / "adoption_candidate/FINAL_READBACK.json"
CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
INDEX, BOOK, EVENTS = "自动财报162阶段验收索引_v1.json", "阶段进度百分比_当前.json", "验收记录.jsonl"
NAMES = (BOOK, EVENTS, INDEX)
JOURNAL = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
PREVIOUS = LANES / "monthly/daily_month_next_after_wave26_board_recovery/adoption_candidate/FINAL_READBACK.json"
PREVIOUS_SHA = "3f957b8f783cceb0c28e66128b89acfd3b973cbe8cb109fac8f1d390496a3d15"
DAILY_AXIS = "OTHER39_daily6_formal_axis_current"
MONTH_AXIS = "MONTH61_formal_axis_current"
BASE = {DAILY_AXIS: [904, 53960706], MONTH_AXIS: [662, 19069210]}


class Pending(ValueError):
    pass


def timestamp(value):
    value = datetime.fromisoformat(value)
    need(value.utcoffset() is not None, "WAVE27_RECEIPT_TIMEZONE_REQUIRED")
    return value


def zero(value):
    return type(value) is int and value == 0


def exact(path, ref):
    need(pin(path) == ref, "EXACT_ORIGINAL_RECEIPT_OWNER_OR_BYTES_DRIFT:" + str(path))
    return read_pin(ref)


def load_source(path, name, digest):
    raw = path.read_bytes()
    need(path.resolve() == path and sha256(raw).hexdigest() == digest, "SEALED_INPUT_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def no_shared_access():
    def audit(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
            raise PermissionError("READONLY_NO_NETWORK_OR_PRODUCTION_LEASE")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        need(path.suffix != ".lock", "NO_LOCK_OPEN_IN_PREVIEW")
        if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
            need(path.is_relative_to(HERE) or path == Path(os.devnull), "NO_SHARED_WRITE_IN_PREVIEW")
        need(path.suffix not in {".parquet", ".npy", ".npz", ".gz", ".zip", ".zst", ".arrow", ".feather"},
             "NO_LICENSED_PAYLOAD_BODY_OPEN_IN_PREVIEW")
    sys.addaudithook(audit)


def current_books():
    if (JOURNAL / "active.json").exists():
        raise Pending("FORMAL_SHARED_JOURNAL_BUSY")
    refs = {n: pin(CONTROL / n) for n in NAMES}
    state = read_pin(refs[BOOK])
    events = [json.loads(line) for line in checked(refs[EVENTS]).read_bytes().splitlines()]
    index = read_pin(refs[INDEX])
    previous = pin(PREVIOUS)
    prior = read_pin(previous)
    need(previous["sha256"] == PREVIOUS_SHA and prior["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and prior["scope"] == ["other39-daily6.01.2024", "month61.31.2018"] and prior["counts"] == BASE
         and prior["repeat_added"] == 0 and all(events.count(event) == 1 for event in prior["formal_events"])
         and {n: [state[n]["accepted_bucket_years"], state[n]["accepted_keys"]] for n in BASE} == BASE,
         "ORIGINAL_DAILY904_MONTH662_OR_LAST_FORMAL_PAIR_DRIFT")
    return refs, state, events, index, previous


def intervening_cross(lock, fiscal):
    if not os.path.lexists(CROSS_BOARD):
        return None
    need(CROSS_BOARD.is_dir() and CROSS_BOARD.resolve() == CROSS_BOARD, "CROSS2017_REAL_ATTEMPT_OWNER_REQUIRED")
    parent_path = CROSS_BOARD / "WAIT.json"
    if not parent_path.is_file():
        raise Pending("WAIT_ACTUAL_CROSS2017_016_024_PARENT")
    parent_ref = pin(parent_path)
    parent = read_pin(parent_ref)
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and type(parent["native_exit"]) is int,
         "CROSS2017_ACTUAL_PARENT_WAIT_REQUIRED")
    if not zero(parent["native_exit"]):
        raise Pending("WAIT_CROSS2017_FAILED_ATTEMPT_RESOLUTION:" + str(parent["native_exit"]))
    final_path = CROSS_BOARD / "NATIVE_TERMINAL_READBACK.json"
    if not final_path.is_file():
        raise Pending("WAIT_ACTUAL_CROSS2017_016_024_SAME_INODE_RELEASE")
    final_ref = pin(final_path)
    final = read_pin(final_ref)
    launch = exact(CROSS_BOARD / "LAUNCH.json", parent["launch"])
    result = exact(CROSS_BOARD / "RESULT.json", final["result"])
    release = exact(CROSS_BOARD / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    slot = exact(CROSS / "SLOT-attempt-001.json", launch["slot"])
    completion = exact(ROOT / "因子研究与量化选股/V1.2全量验收/cross26_2017_00_offsets016_024_run_001/COMPLETED.json",
                       final["completion"])
    got = exact(CROSS_BOARD / "LOCK_ACQUIRED.json", result["acquisition"])
    need(final["status"] == "ACTUAL_CROSS26_2017_00_016_024_PARENT_AND_AB_SAME_INODE_CLOSED"
         and result["status"] == "CROSS26_2017_00_016_024_ORIGINAL_NATIVE_A_B_PASSED"
         and (final["keys"], final["fixed_HELD_samples"], final["formal_credit"]) == (16224, 15, 0)
         and final["full_bucket_year"] is result["full_bucket_year"] is False
         and all(d["scope"] == "cross26.00.2017" and d["segment"] == "016_024"
                 for d in (final, result, slot, parent, launch, release))
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == parent["pid"] == got["pid"] == launch["identity"][0]
         and launch["argv"][-3:] == [str(CROSS / "managed.py"), "native-child", launch["slot"]["sha256"]]
         and sha256((CROSS / "managed.py").read_bytes()).hexdigest() == CROSS_MANAGED_SHA
         and parent["stdout"] == pin(CROSS_BOARD / "native.stdout") and parent["stderr"] == pin(CROSS_BOARD / "native.stderr")
         and read_pin(parent["stdout"]) == result and got["slot"] == result["slot"] == launch["slot"]
         and release["parent_wait"] == final["native_wait"] == parent_ref
         and release["result"] == final["result"] and release["completion"] == final["completion"] == result["completion"]
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["acquired"] is release["closed"] is True
         and {k: release[k] for k in lock} == {k: got[k] for k in lock} == slot["shared_lock"] == lock
         and slot["predecessors"]["refs"]["wave27"]["formal"] == fiscal["final"]
         and got["latest_real_predecessor_release"] == fiscal["same_inode_release"]
         and result["native_phases"] == final["native_phases"]
         and result["descriptor_closed"] is True
         and completion["status"] == "SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE",
         "EXACT_INTERVENING_CROSS2017_SAME_INODE_CUSTODY_REQUIRED")
    root = CROSS_BOARD / "native/cross26.00.2017.segment.016_024"
    phases = final["native_phases"]
    for role in ("compute", "check"):
        child = exact(root / (role + ".launch.json"), phases[role + "_launch"])
        stopped = exact(root / (role + ".exit.json"), phases[role + "_exit"])
        need(stopped["source"] == "OWN_SUBPROCESS_WAIT" and zero(stopped["native_exit"])
             and stopped["pid"] == child["pid"] and stopped["identity"] == child["identity"],
             "CROSS2017_ORIGINAL_A_B_REQUIRED_BEFORE_PAIR")
    clocks = [timestamp(t) for t in (fiscal["formal_at"], launch["at"], got["at"], result["at"], parent["at"],
                                     release["acquired_at"], release["closed_at"])]
    need(clocks == sorted(clocks), "CROSS2017_INTERVENING_ACTUAL_CLOCK_DRIFT")
    return {"terminal": final_ref, "release": final["same_inode_release"], "parent": parent_ref,
            "phases": phases, "completion": final["completion"], "closed_at": release["closed_at"]}


def custody():
    refs, state, events, index, previous = current_books()
    lock = lock_stat(REAL_LOCK)
    module = load_source(CROSS / "preflight.py", "_wave27_pair_actual_fiscal_custody", CROSS_PREFLIGHT_SHA)
    fiscal = module.fiscal_custody(state, events, index, {"fiscal_index": refs[INDEX]}, lock)
    if fiscal.get("status", "").startswith("WAIT_"):
        raise Pending(fiscal["status"])
    fiscal |= {"final": fiscal["formal"], "actual_native": fiscal["native_terminal"],
               "actual_native_wait": fiscal["native_wait"]}
    cross = intervening_cross(lock, fiscal)
    latest = cross["closed_at"] if cross else fiscal["released_at"]
    need(refs == {n: pin(CONTROL / n) for n in NAMES} and lock_stat(REAL_LOCK) == lock
         and not (JOURNAL / "active.json").exists(), "WAVE27_PAIR_THREE_BOOK_OR_INODE_MOVED")
    native = read_pin(fiscal["actual_native"])
    wait = read_pin(fiscal["actual_native_wait"])
    return {"fiscal": fiscal, "previous_pair": previous, "cross_if_preceded": cross, "shared_lock": lock,
            "books": refs, "proof": native["production_verification"], "closed_at": fiscal["released_at"],
            "posted_at": fiscal["formal_at"], "last_predecessor_released_at": latest, "pid": wait["pid"]}


def handoff(live):
    return live["fiscal"] | {"cross_if_preceded": live["cross_if_preceded"],
                             "last_predecessor_released_at": live["last_predecessor_released_at"]}


def fiscal_gate(lock, formal, *, sealed=False):
    live = read_pin(pin(HERE / "PREDECESSORS.json")) if sealed else custody()
    need(live["shared_lock"] == lock and live["fiscal"]["final"] == formal
         and Path(formal["path"]) == FISCAL_FINAL, "PAIR_REQUIRES_ACTUAL_FISCAL130_FINAL")
    if sealed:
        read_pin(formal)
        read_pin(live["fiscal"]["same_inode_release"])
        if live["cross_if_preceded"]:
            read_pin(live["cross_if_preceded"]["terminal"])
            read_pin(live["cross_if_preceded"]["release"])
    return handoff(live)


def validate(case, formal, identities, openers):
    c, _, sources, *_, queue = case
    live = custody()
    wave = live["fiscal"]
    need(not set(openers) - {os.getpid()}, "SHARED_PRODUCTION_INODE_HELD_BY_UNRELATED_PROCESS")
    need(c["shared_lock"] == live["shared_lock"] and queue["fiscal130"] == wave["final"] == formal
         and queue["formal_three_books"] == live["books"] and read_pin(sources["custody"]) == live,
         "FISCAL130_CURRENT_BOOKS_OR_ACTUAL_CUSTODY_NO_LONGER_MATCH_STAGE")
    original_wait = read_pin(wave["actual_native_wait"])
    orig_launch = read_pin(original_wait["launch"])
    need(identities(original_wait["pid"]) != tuple(orig_launch["identity"]), "FISCAL130_NATIVE_PARENT_STILL_LIVE")
    return {"formal": formal, "index": live["books"][INDEX], "progress": live["books"][BOOK],
            "events": live["books"][EVENTS], "wait": wave["actual_native_wait"], "proof": live["proof"],
            "release": wave["same_inode_release"], "closed_at": live["closed_at"], "posted_at": live["posted_at"],
            "fiscal_pid": live["pid"], "last_predecessor_released_at": live["last_predecessor_released_at"],
            "wave27_handoff": handoff(live)}

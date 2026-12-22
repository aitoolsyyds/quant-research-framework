"""Bind the real Wave28 → Month29 → Cross032/040 chain for this new pair."""
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from types import FunctionType

from contract import HERE, LANES, REAL_LOCK, ROOT, lock_stat, need, pin, read_pin

CROSS = LANES / "cross26/wave19_2017_00_032_040_after_month29_candidate"
CROSS_BOARD = CROSS / "attempt-001"
CROSS_WATCH = CROSS / "controller_after_actual_month29_001"
FISCAL_FINAL = LANES / "fiscal/wave28_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"
CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
INDEX, BOOK, EVENTS = "自动财报162阶段验收索引_v1.json", "阶段进度百分比_当前.json", "验收记录.jsonl"
NAMES = (BOOK, EVENTS, INDEX)
JOURNAL = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
PREVIOUS = LANES / "monthly/daily_month_next_after_wave27_import_recovery_candidate/adoption_candidate/FINAL_READBACK.json"
PREVIOUS_SHA = "de3f06ecd8d8ebdbd65c6dc4e618bc6c344dd9e1c7e3c150fc0332fc10411dc3"
DAILY_AXIS, MONTH_AXIS = "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"
BASE = {DAILY_AXIS:[905,54030066], MONTH_AXIS:[663,19093915]}
PROJECTION = {DAILY_AXIS:[906,54092922], MONTH_AXIS:[664,19121914]}


class Pending(ValueError):
    pass


def load_source(path, name, digest):
    data = path.read_bytes()
    need(path.resolve()==path and sha256(data).hexdigest()==digest,"SEALED_SOURCE_DRIFT:"+str(path))
    spec = spec_from_file_location(name,path)
    mod = module_from_spec(spec)
    exec(compile(data,str(path),"exec"),vars(mod))
    return mod


ORIGINAL = load_source(CROSS/"preflight.py","_daily03_original_cross_custody",
                       "a3b33ee9a7332dc78949baf759168668105b8da631d9824c83f29b3bc1b806f7")


def timestamp(val):
    ts = datetime.fromisoformat(val)
    need(ts.utcoffset() is not None,"ORIGINAL_AWARE_CLOCK_REQUIRED")
    return ts


def zero(val):
    return type(val) is int and val == 0


def exact(path, ref):
    need(pin(path)==ref,"EXACT_DAILY03_RECEIPT_PATH_OR_SHA:"+str(path))
    return read_pin(ref)


def no_shared_access():
    # Metadata-only preview/stage uses the established repaired guard with a new write owner.
    old = LANES / "monthly/daily_month_next_after_wave27_import_recovery_candidate/managed_pair_candidate/fiscal_gate.py"
    raw = old.read_bytes()
    need(sha256(raw).hexdigest()=="9b37f4532c29a9fe8f1bc50f062b79a9fba3460ebf203ecedf81a8b246f44383",
         "ORIGINAL_REPAIRED_STAGE_GUARD_DRIFT")
    import ast
    import os
    fn, = [node for node in ast.parse(raw).body if isinstance(node,ast.FunctionDef) and node.name=="no_shared_access"]
    scope = globals() | {"os":os}
    exec(compile(ast.Module([fn],type_ignores=[]),str(old),"exec"),scope)
    scope["no_shared_access"]()


def current_books(historical):
    refs = {n:pin(CONTROL/n) for n in NAMES}
    state = read_pin(refs[BOOK])
    events = [json.loads(line) for line in (CONTROL/EVENTS).read_bytes().splitlines()]
    previous = pin(PREVIOUS)
    prior = read_pin(previous)
    counts = {n:[state[n]["accepted_bucket_years"],state[n]["accepted_keys"]] for n in BASE}
    need(previous["sha256"]==PREVIOUS_SHA and prior["scope"]==["other39-daily6.02.2024","month61.33.2018"]
         and prior["counts"]==BASE and all(events.count(x)==1 for x in prior["formal_events"]),
         "EXACT_ACTUAL_PRIOR_DAILY905_MONTH663_REQUIRED")
    need(counts==BASE or (historical and counts==PROJECTION),"DAILY03_MONTH36_CURRENT_FORMAL_BASELINE_CHANGED")
    return refs,previous


def cross_latest(lock, monthly):
    path = CROSS_WATCH / "RESULT.json"
    if not path.is_file():
        reason = "WAIT_CROSS032_040_FAILED_ATTEMPT_REVIEW" if (CROSS_WATCH/"FAILURE.json").is_file() else                  "WAIT_ACTUAL_CROSS032_040_A_B_PARENT_AND_UPDATED_SAME_INODE_RELEASE"
        raise Pending(reason)
    observed = read_pin(pin(path))
    term = exact(CROSS_BOARD/"NATIVE_TERMINAL_READBACK.json",observed["terminal"])
    released = exact(CROSS_BOARD/"SAME_INODE_RELEASE.json",observed["same_inode_release"])
    parent = exact(CROSS_BOARD/"WAIT.json",term["native_wait"])
    launch = exact(CROSS_BOARD/"LAUNCH.json",parent["launch"])
    result = exact(CROSS_BOARD/"RESULT.json",term["result"])
    got = exact(CROSS_BOARD/"LOCK_ACQUIRED.json",result["acquisition"])
    slot = exact(CROSS/"SLOT-attempt-001.json",launch["slot"])
    need(observed["status"]=="CROSS032_040_ACTUAL_ORIGINAL_A_B_AND_RELEASE_PROVED"
         and term["status"]=="ACTUAL_CROSS26_2017_00_032_040_PARENT_AND_AB_SAME_INODE_CLOSED"
         and all(s["scope"]=="cross26.00.2017" and s["segment"]=="032_040" for s in (observed,term,result,slot))
         and observed["formal_bucket_credit"]==term["formal_credit"]==0 and term["full_bucket_year"] is False
         and (observed["keys"],term["keys"],observed["fixed_HELD_samples"],term["fixed_HELD_samples"])==(16224,16224,13,13)
         and parent["source"]=="ACTUAL_PARENT_WAIT" and zero(parent["native_exit"]) and launch["source"]=="ACTUAL_CHILD_LAUNCH"
         and parent["pid"]==launch["pid"]==got["pid"] and parent["stdout"]==pin(CROSS_BOARD/"native.stdout")
         and read_pin(parent["stdout"])==result and term["native_phases"]==result["native_phases"]
         and released["parent_wait"]==term["native_wait"] and released["result"]==term["result"]
         and observed["same_inode_release"]==term["same_inode_release"] and ORIGINAL.O.closure(released,lock)
         and {n:got[n] for n in lock}==slot["shared_lock"]==lock
         and observed["month29_release"]==got["latest_real_predecessor_release"]==
             slot["predecessors"]["refs"]["same_inode_release"]==monthly["same_inode_release"],
         "EXACT_CROSS032_040_MONTH29_LINEAGE_OR_RELEASE_CHANGED")
    phases = {}
    for mode in ("compute","check"):
        src = CROSS_BOARD/"native/cross26.00.2017.segment.032_040"
        a = exact(src/(mode+".launch.json"),term["native_phases"][mode+"_launch"])
        b = exact(src/(mode+".exit.json"),term["native_phases"][mode+"_exit"])
        need(b["source"]=="OWN_SUBPROCESS_WAIT" and zero(b["native_exit"]) and b["pid"]==a["pid"] and b["identity"]==a["identity"],
             "EXACT_CROSS032_040_NATIVE_PHASE_DRIFT:"+mode)
        phases[mode] = term["native_phases"][mode+"_exit"]
    ORIGINAL.O.timestamps(monthly["completed_at"],got["at"],parent["at"],released["closed_at"],observed["at"])
    return {"watcher":pin(path),"terminal":observed["terminal"],"release":observed["same_inode_release"],
            "parent":term["native_wait"],"AB":phases,"closed_at":released["closed_at"],"completed_at":observed["at"]}


def custody(*, historical=False):
    if not historical and (JOURNAL/"active.json").exists():
        raise Pending("FORMAL_SHARED_JOURNAL_BUSY")
    refs, previous = current_books(historical)
    lock = lock_stat(REAL_LOCK)
    try:
        if not historical:
            fiscal = ORIGINAL.fiscal_latest(lock)
        else:
            stage = read_pin(pin(HERE/"PREDECESSORS.json"))
            # Fiscal snapshot exact for the signed stage; the pair's own post may have appended both events.
            original = (FISCAL_FINAL).read_bytes()
            old_book = json.loads(original)["formal_books"]
            current = (CONTROL/EVENTS).read_bytes()
            need(stage["books"]==old_book and refs[INDEX]==old_book[INDEX]
                 and sha256(current[:old_book[EVENTS]["bytes"]]).hexdigest()==old_book[EVENTS]["sha256"],
                 "ORIGINAL_WAVE28_THREE_BOOK_PREFIX_CHANGED")
            function = ORIGINAL.fiscal_latest
            def historical_pin(path):
                return old_book[path.name] if path.parent==CONTROL and path.name in old_book else pin(path)
            checker = FunctionType(function.__code__,function.__globals__|{"pin":historical_pin})
            fiscal = checker(lock)
        month = ORIGINAL.monthly_latest(lock,fiscal)
        if month is None:
            raise Pending("WAIT_EXACT_RESERVED_MONTH29_2012")
        cross = cross_latest(lock,month)
    except ORIGINAL.Pending as exc:
        raise Pending(str(exc)) from exc
    need(refs=={key:pin(CONTROL/key) for key in NAMES} and lock_stat(REAL_LOCK)==lock,
         "ACTUAL_DAILY03_PREDECESSOR_BOOKS_OR_INODE_MOVED")
    f = exact(FISCAL_FINAL,fiscal["formal"])
    native = read_pin(f["native_readback"])
    wait = read_pin(f["native_wait"])
    fiscal |= {"final":fiscal["formal"],"actual_native":f["native_readback"],"actual_native_wait":f["native_wait"]}
    return {"fiscal":fiscal,"previous_pair":previous,"cross_if_preceded":cross,"month29":month,"shared_lock":lock,
            "books":refs,"proof":native["production_verification"],"closed_at":read_pin(f["same_inode_release"])["closed_at"],
            "posted_at":fiscal["formal_at"],"last_predecessor_released_at":cross["completed_at"],"pid":wait["pid"]}


def handoff(live):
    return live["fiscal"] | {"cross_if_preceded":live["cross_if_preceded"],"month29":live["month29"],
                             "last_predecessor_released_at":live["last_predecessor_released_at"]}


def fiscal_gate(lock,formal,*,sealed=False):
    live = read_pin(pin(HERE/"PREDECESSORS.json")) if sealed else custody()
    need(live["shared_lock"]==lock and live["fiscal"]["final"]==formal,"EXACT_FISCAL132_AND_CROSS032_040_STAGE_REQUIRED")
    if sealed:
        observed = custody(historical=True)
        need(handoff(observed)==handoff(live),"SEALED_FISCAL_MONTH_CROSS_CUSTODY_DRIFT")
    return handoff(live)


def validate(case,formal,identities,openers):
    c,_,sources,*_,queue = case
    live = custody()
    wave = live["fiscal"]
    import os
    need(not set(openers)-{os.getpid()} and c["shared_lock"]==live["shared_lock"]
         and queue["fiscal132"]==wave["final"]==formal and queue["formal_three_books"]==live["books"]
         and read_pin(sources["custody"])==live,"DAILY03_MONTH36_LIVE_PREDECESSOR_OR_OWNER_CHANGED")
    original = read_pin(wave["actual_native_wait"])
    launch = read_pin(original["launch"])
    need(identities(original["pid"])!=tuple(launch["identity"]),"FISCAL132_NATIVE_PARENT_STILL_LIVE")
    return {"formal":formal,"index":live["books"][INDEX],"progress":live["books"][BOOK],"events":live["books"][EVENTS],
            "wait":wave["actual_native_wait"],"proof":live["proof"],"release":live["cross_if_preceded"]["release"],
            "closed_at":live["closed_at"],"posted_at":live["posted_at"],"fiscal_pid":live["pid"],
            "last_predecessor_released_at":live["last_predecessor_released_at"],"wave27_handoff":handoff(live)}

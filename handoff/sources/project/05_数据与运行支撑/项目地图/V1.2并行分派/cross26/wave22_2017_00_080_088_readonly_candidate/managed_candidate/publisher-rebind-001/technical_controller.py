"""Connect the unmodified C140 controller to the selected Wave31 and Cross080 predecessors."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
CHECK = HERE.parent / "check.py"
OLD = HERE.parents[1] / "latest_custody_candidate/preview.py"
LANES = HERE.parents[3]
PAIR = LANES / "monthly/next_after_day908_month666_candidate/preflight.py"
CROSS = LANES / "cross26/wave22_2017_00_080_088_readonly_candidate/managed_candidate"
CROSS_READER = CROSS / "terminal_readback.py"
INDEPENDENT = CROSS / "controller_after_fiscal138_001/INDEPENDENT_TERMINAL_READBACK_V2.json"
CROSS_PATHS = {role: CROSS / "attempt-001" / name for role, name in
               (("parent_wait", "WAIT.json"), ("terminal", "NATIVE_TERMINAL_READBACK.json"),
                ("release", "SAME_INODE_RELEASE.json"))}
IDLE = HERE / "COORDINATOR_IDLE_WINDOW.json"
WORK = {"scope": "tech265.00.2014.123136", "day": "other39-daily6.06.2024", "month": "month61.31.2019"}
CHECK_SHA = "5c7ff4f62c8bed792711cc4487ae66c4d996c9c103f98341ac793f617be6310d"
OLD_SHA = "8f1217915168c46e8b1e9bacb19bf246115248ae439b4ee0a09056819ce27cc2"
PAIR_SHA = "d9007ccad59ac4671e5d00f9646a0b9c8cc918fd564d679a7749a97d44a3a4ce"
READER_SHA = "f85d20276dc15418098f9e96833b434809deb8d30a9f74576bd8cb9b06f38145"


def need(ok, label):
    if not ok:
        raise ValueError(label)


def pin(path, wanted=None):
    need(path.resolve(strict=True) == path, "EXACT_CANONICAL_RECEIPT_REQUIRED:" + path.name)
    data = path.read_bytes()
    digest = sha256(data).hexdigest()
    need(wanted is None or wanted == digest, "PINNED_SOURCE_OR_RECEIPT_CHANGED:" + path.name)
    return {"path": str(path), "bytes": len(data), "sha256": digest}


def record(ref, path):
    need(path.resolve(strict=True) == path, "EXACT_CANONICAL_RECEIPT_REQUIRED:" + path.name)
    data = path.read_bytes()
    need(ref == {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()},
         "SELECTED_RECEIPT_CHANGED:" + path.name)
    return json.loads(data)


def load(path, wanted, name):
    pin(path, wanted)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def original():
    previous = load(OLD, OLD_SHA, "_storage_previous_preview")
    previous.load("contract")
    ancestor = previous.load("predecessor")
    entry = previous.load("storage_original_controller")
    need(entry.C.SCOPE == WORK["scope"] and entry.E == previous.ORIGINAL / "controller.py"
         and entry.OWNER == entry.ATTEMPT / "native_123136_2014"
         and entry.LOCK == entry.C.LOCK, "ORIGINAL_SCOPE_OWNER_AND_LOCK_REQUIRED")
    return entry, ancestor


def wiring(launcher):
    return {"launcher": pin(launcher), "original_138_control": pin(CHECK, CHECK_SHA),
            "cross_terminal_reader": pin(CROSS_READER, READER_SHA), "cross_control": pin(PAIR, PAIR_SHA)}


def bind(entry, ancestor, launcher, verified, identity):
    """Keep exact original slot, descriptor, roles and waits. Rebind the predecessor and child command."""
    original_slot = entry.slot
    ancestor.validate = verified
    entry.command = lambda *args: [str(entry.PY), "-I", "-B", "-u", str(launcher), *map(str, args)]

    def guarded_slot(digest, expected, *, live, check_current):
        ref, signed = original_slot(digest, expected, live=live, check_current=check_current)
        predecessor = signed["predecessor"]
        idle = predecessor["idle_window"]
        start, end = entry.timestamp(signed["start_at"]), entry.timestamp(signed["end_at"])
        need(predecessor["governed_wiring"] == identity
             and entry.timestamp(idle["not_before"]) <= start < end <= entry.timestamp(idle["launch_by"]),
             "ORIGINAL_SLOT_MUST_BIND_THIS_LAUNCHER_AND_COORDINATOR_WINDOW")
        return ref, signed

    entry.slot = guarded_slot


def actual_fiscal(entry):
    control = pin(CHECK, CHECK_SHA)
    run = subprocess.run([str(entry.PY), "-I", "-B", str(CHECK), "gate"],
                         capture_output=True, timeout=25, close_fds=True, check=False)
    ans = json.loads(run.stdout)
    need(control == pin(CHECK, CHECK_SHA) and run.returncode in (0, 75),
         "ORIGINAL_138_METADATA_GATE_REFUSED:" + ans.get("reason", ans.get("status", "UNKNOWN")))
    fiscal = ans.get("actual_verified_138")
    if fiscal is None:
        raise entry.C.Pending(ans["reason"])
    need(fiscal["status"] == "ACTUAL_WAVE31_FISCAL138_SAME_INODE_AND_THREE_BOOKS_VERIFIED"
         and fiscal["books"] == ans["formal_books"] and ans["formal_counts"] == {
             "fiscal_months": 138, "fiscal_keys": 53643870,
             "OTHER39_daily6_formal_axis_current": [908, 54214608],
             "MONTH61_formal_axis_current": [666, 19173093]},
         "EXACT_ACTUAL_138_908_666_REQUIRED")
    return ans, fiscal


def actual_cross(entry, fiscal):
    if CROSS_PATHS["parent_wait"].is_file():
        wait = record(pin(CROSS_PATHS["parent_wait"]), CROSS_PATHS["parent_wait"])
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
             and (wait["scope"], wait["segment"]) == ("cross26.00.2017", "080_088"),
             "ACTUAL_CROSS080_PARENT_NONZERO_OR_WRONG_PRESERVE")
    if not all(path.is_file() for path in CROSS_PATHS.values()):
        raise entry.C.Pending("WAIT_ACTUAL_CROSS080_088_PARENT_A_B_AND_SAME_INODE_RELEASE")
    if not INDEPENDENT.is_file():
        raise entry.C.Pending("WAIT_ORIGINAL_COORDINATOR_INDEPENDENT_CROSS080_088_READBACK")
    pair = load(PAIR, PAIR_SHA, "_storage_exact_cross_receipts")
    path_ref = pin(INDEPENDENT)
    proof, rc = pair.cross_receipts(fiscal, CROSS_PATHS, INDEPENDENT, path_ref["sha256"])
    need(rc == 0 and proof["independent_readback"] == path_ref, "ACTUAL_CROSS080_INDEPENDENT_BINDING_REQUIRED")
    closure = record(proof["release"], CROSS_PATHS["release"])
    return proof | {"closed_at": closure["closed_at"]}


def check_idle(entry, receipt, fiscal, cross, not_before):
    expected = {"issuer_chat": entry.C.ISSUER, "scope": WORK["scope"], "case": "EXCLUSIVE_TECH_123136_2014_IDLE_WINDOW",
                "fiscal138": fiscal["formal"], "cross080": cross["independent_readback"],
                "latest_release": cross["release"], "formal_books": fiscal["books"],
                "day_month_priority": [WORK["day"], WORK["month"]],
                "day_month_disposition": "NO_PRIORITY_DAY_MONTH_SLOT_DUE_BEFORE_TECH_A_B_RELEASE",
                "reserve_until_original_release": True}
    allowed = set(expected) | {"not_before", "launch_by", "observed_at"}
    need(set(receipt) == allowed and all(receipt[k] == v for k, v in expected.items()), "IDLE_WINDOW_CUSTODY_OR_QUEUE_PRIORITY_CHANGED")
    observed, start, end = (entry.timestamp(receipt[k]) for k in ("observed_at", "not_before", "launch_by"))
    now = datetime.now(timezone.utc)
    need(entry.timestamp(not_before) <= observed <= start < end and observed <= now
         and (end - start).total_seconds() <= 1800,
         "IDLE_WINDOW_MUST_FOLLOW_CROSS_RELEASE_INSIDE_ORIGINAL_START_WINDOW")
    if now >= end:
        raise entry.C.Pending("WAIT_CURRENT_COORDINATOR_IDLE_WINDOW_EXPIRED")
    return {k: receipt[k] for k in ("observed_at", "not_before", "launch_by")}


def predecessor(entry, identity, context):
    report, fiscal = actual_fiscal(entry)
    context["verified_fiscal_138"] = fiscal["formal"]
    cross = actual_cross(entry, fiscal)
    context["verified_cross080"] = cross
    if not IDLE.is_file():
        raise entry.C.Pending("WAIT_ORIGINAL_COORDINATOR_CONFIRMED_IDLE_WINDOW_WITH_DAY_MONTH_PRIORITY")
    idle_ref = pin(IDLE)
    stamp = max(fiscal["formal_at"], fiscal["released_at"], cross["closed_at"], key=entry.timestamp)
    moment = check_idle(entry, record(idle_ref, IDLE), fiscal, cross, stamp)
    if any(pin(Path(ref["path"])) != ref for ref in fiscal["books"].values()):
        raise entry.C.Pending("FORMAL_BOOKS_MOVED_REBIND_BEFORE_ANY_SLOT")
    context["idle_window"] = idle_ref
    return {"scope": WORK["scope"], "same_inode": report["inode_metadata"], "latest_successor": fiscal,
            "cross080": cross, "idle_window": moment | {"receipt": idle_ref}, "minimum_start": moment["not_before"],
            "governed_wiring": identity}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "USE_EXACT_ISOLATED_ORIGINAL_ENVIRONMENT")
    entry, ancestor = original()
    identity = wiring(Path(__file__).resolve())
    context = {"scope": WORK["scope"], "formal_credit": 0}
    bind(entry, ancestor, Path(__file__).resolve(), lambda: predecessor(entry, identity, context), identity)
    try:
        answer, code = entry.main()
        return context | answer, code
    except (entry.C.Pending, BlockingIOError) as issue:
        return context | {"status": "WAITING_NO_COMPUTE", "reason": str(issue)}, 75


if __name__ == "__main__":
    try:
        answer, code = main()
    except (ValueError, OSError, KeyError, AssertionError, TypeError, subprocess.SubprocessError) as issue:
        answer, code = {"status": "REJECTED_OR_FAILURE_PRESERVED", "reason": str(issue), "formal_credit": 0}, 2
    print(json.dumps(answer, ensure_ascii=False), flush=True)
    raise SystemExit(code)

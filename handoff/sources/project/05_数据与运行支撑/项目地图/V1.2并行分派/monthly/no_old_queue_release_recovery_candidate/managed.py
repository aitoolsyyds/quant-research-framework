"""Private one-year MONTH61 recovery. The original paused route must be clear first."""
from contextlib import ExitStack
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import preflight as P

SCOPE = P.SCOPE
RUN = P.PILOT
ORDER = HERE / "ORDER.json"
ENTRY = HERE / "entry.py"
NODE = RUN / f"{SCOPE}.native_plan.json"
YEAR_READSET = RUN / "YEAR_READSET.json"
COORDINATOR = "REF_REDACTED"
BOOK_ROOT = P.FACTOR / "中控/新中控接手_2026-12-01"
INDEX = BOOK_ROOT / "自动财报162阶段验收索引_v1.json"


class Pending(ValueError):
    pass


def observed(*, plan=False):
    argv = [sys.executable, "-I", "-B", str(HERE / "preflight.py")]
    if plan:
        argv.append("--plan")
    child = subprocess.run(argv, cwd=P.ROOT, capture_output=True, text=True, timeout=120, check=False)
    P.need(child.returncode == 0, "ORIGINAL_METADATA_READBACK_FAILED:" + child.stderr[-1600:])
    return json.loads(child.stdout)


def route_clear(evidence, *, legacy_lease_pid=None):
    old = evidence["native_original_code_and_route"]
    P.need(evidence["scope"] == SCOPE and old["old_scope_selected_in_lane"]["id"] == "lane1"
           and old["bucket39_attempt_started"] is False, "WRONG_ROUTE_OR_EXISTING_BUCKET39_PRESERVE")
    if old["old_router_identity_still_present"] or old["old_check_identity_still_present"]:
        raise Pending("WAIT_ORIGINAL_LANE1_AND_38_2025_PROCESS_IDENTITIES_TO_CLEAR")
    for path, pids in old["observed_legacy_lease_openers"].items():
        allowed = [legacy_lease_pid] if path in (str(P.OLD_LANE),str(P.OLD_GC_QUEUE)) and legacy_lease_pid is not None else []
        if pids != allowed:
            raise Pending("WAIT_ACTUAL_LEGACY_LANE_AND_SCOPE_DESCRIPTOR_RELEASE:" + path)


def save(path, value):
    raw = (json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode()
    if not path.exists():
        with path.open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    P.need(path.resolve() == path and path.read_bytes() == raw, "PRESERVE_EXISTING_DIFFERENT_PRIVATE_PLAN")
    return P.pin(path)


def candidate_plan():
    evidence = observed(plan=True)
    source_plan = evidence["plan"]
    P.need(P.pin(ENTRY)["sha256"] == P.W7_ENTRY_SHA and not os.path.lexists(RUN / "native_state")
           and not os.path.lexists(RUN / "runs"), "WAVE7_ADAPTER_DRIFT_OR_PRIOR_NATIVE_ATTEMPT_PRESERVE")
    RUN.mkdir(exist_ok=True)
    readset = save(YEAR_READSET, evidence["readset"])
    task = source_plan["task"] | {key: source_plan["task"][key][:3] + [str(ENTRY), str(RUN), phase, SCOPE]
                                 for key, phase in (("command","compute"),("check_command","check"))}
    binding = source_plan["isolated_binding"] | {"task": task, "adapter": P.pin(ENTRY), "year_readset": readset}
    sys.path.insert(0, str(P.PIPE / "scheduler_v2"))
    from contracts import digest
    node = save(NODE, source_plan | {"task": task, "isolated_binding": binding, "identity": digest(binding)})
    return {"status": "EXACT_PRIVATE_ANNUAL_PLAN_SEALED_NO_NATIVE_START", "scope": SCOPE,
            "node": node, "readset": readset, "production_started": False, "formal_written": False}


def metadata(path):
    st = path.lstat()
    P.need(path.resolve() == path and st.st_nlink == 1, "SHARED_OR_LEGACY_LOCK_INODE_DRIFT")
    return {"path": str(path), "device": st.st_dev, "inode": st.st_ino}


def slot_fields(evidence, *, lease_pid=None):
    route_clear(evidence, legacy_lease_pid=lease_pid)
    allowed = [lease_pid] if lease_pid is not None else []
    if P.openers(P.LOCK) != allowed:
        raise Pending("WAIT_ACTUAL_SHARED_PRODUCTION_INODE_UNUSED")
    node, readset = P.pin(NODE), P.pin(YEAR_READSET)
    frozen = P.exact(node)
    P.need(frozen["isolated_binding"]["year_readset"] == readset and frozen["task"]["id"] == SCOPE
           and frozen["isolated_binding"]["adapter"] == P.pin(ENTRY) and P.pin(ENTRY)["sha256"] == P.W7_ENTRY_SHA,
           "PRIVATE_EXACT_ANNUAL_NODE_AND_ADAPTER_DRIFT")
    P.need(not any((RUN / name).exists() for name in ("runs", "native_state", "LEASE.json", "FAILED.json")),
           "PRIVATE_PRIOR_ATTEMPT_PRESERVE")
    route = evidence["native_original_code_and_route"]
    return {"schema":"MONTH61_FRESH39_2010_FROM_PAUSED_ROUTE_V1", "scope":SCOPE,
            "issuer_chat":COORDINATOR, "decision":"RUN_ONLY_MONTH61_39_2010",
            "node":node,"readset":readset,"original_gc_node":evidence["old_gc_node"],
            "exact_original_lane_start":route["old_lane_start"],
            "old_lane_terminal":route["lane_terminal"],"old_check_terminal":route["bucket38_check_terminal"],
            "shared_lock":metadata(P.LOCK),"retired_route_lock":metadata(P.OLD_LANE),
            "retired_gc_queue_lock":metadata(P.OLD_GC_QUEUE),
            "formal_books":{name:P.pin(BOOK_ROOT/name) for name in ("阶段进度百分比_当前.json","验收记录.jsonl",INDEX.name)}}


def approve(digest, *, held=False):
    P.need(os.environ.get("CODEX_THREAD_ID") == COORDINATOR, "ACTUAL_ORIGINAL_COORDINATOR_CHAT_REQUIRED")
    ref = P.pin(ORDER)
    P.need(ref["sha256"] == digest, "EXACT_CURRENT_COORDINATOR_ORDER_DIGEST_REQUIRED")
    order = P.exact(ref)
    expected = slot_fields(observed(), lease_pid=os.getpid() if held else None)
    P.need(order == expected | {k:order[k] for k in ("start_at","end_at")},
           "ORDER_WRONG_SCOPE_NEW_AUTHORITY_OR_CURRENT_READBACK")
    start, close = (datetime.fromisoformat(order[k]) for k in ("start_at","end_at"))
    P.need(start.utcoffset() is not None and close.utcoffset() is not None
           and start <= datetime.now(timezone.utc) < close and (close-start).total_seconds() <= 1800,
           "EXACT_CURRENT_CONTROLLER_WINDOW")
    return ref, order


def original_driver():
    source = P.load(P.W7_RUN, P.W7_RUN_SHA, "_scope39_existing_native_phase_and_b")
    state = RUN / "native_state"
    scope = vars(source) | {"SCOPE": SCOPE, "BUCKET": P.BUCKET, "YEAR": P.YEAR, "RUN": RUN,
        "NODE": NODE, "READSET": YEAR_READSET, "OUT": RUN / "runs" / SCOPE,
        "STATE": state, "ATTEMPTS": state / "attempts" / SCOPE, "note": lambda *_args, **_detail: None}
    for name in ("verify_retained", "native_attempts", "native_phase", "verify"):
        fn = getattr(source,name)
        scope[name] = FunctionType(fn.__code__,scope,name,fn.__defaults__,fn.__closure__)
    return scope


def controlled_phases(driver, node, shared):
    for phase in ("compute","check"):
        driver["native_phase"](node, phase, 1, "fresh", shared)
    driver["verify"]()


def authorized_run(digest):
    ref, order = approve(digest)
    with ExitStack() as held:
        leases = {}
        for field, path in (("retired_gc_queue_lock",P.OLD_GC_QUEUE),
                            ("retired_route_lock",P.OLD_LANE),("shared_lock",P.LOCK)):
            owner = held.enter_context(os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb"))
            fcntl.flock(owner.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            st = os.fstat(owner.fileno())
            proof = order[field]
            P.need((st.st_dev,st.st_ino) == (proof["device"],proof["inode"]), "REACQUIRED_WRONG_INODE")
            leases[field] = owner
        P.need(approve(digest, held=True) == (ref, order), "ACTUAL_SCOPE_OR_CURRENT_ORDER_DRIFT_UNDER_LEASE")
        save(RUN/"LEASE.json", {"slot":ref,"shared_lock":order["shared_lock"],"actual_pid":os.getpid(),
                                "at":datetime.now(timezone.utc).isoformat()})
        (RUN/"scratch").mkdir(exist_ok=False)
        os.environ["TMPDIR"] = str(RUN/"scratch")
        driver = original_driver()
        try:
            controlled_phases(driver, P.exact(order["node"]), leases["shared_lock"])
        except BaseException as issue:
            save(RUN/"FAILED.json",{"slot":ref,"actual_error":str(issue),"formal_written":False})
            raise
    return {"status":"ACTUAL_MONTH39_ORIGINAL_A_B_RETURNED_AND_OWN_DESCRIPTOR_CLOSED",
            "scope":SCOPE,"verified":P.pin(RUN/"VERIFIED.json"),"slot":ref,"formal_written":False}


def main(argv):
    try:
        match argv:
            case ["prepare-private"]:
                return candidate_plan(),0
            case ["preflight"]:
                return {"status":"READY_FOR_ORIGINAL_COORDINATOR_NEW_SCOPE_ORDER",
                        "slot_fields":slot_fields(observed()),"production_started":False},0
            case ["authorized-run",digest]:
                return authorized_run(digest),0
            case _:
                raise ValueError("USE_PREFLIGHT_OR_PREPARE_PRIVATE_OR_ORIGINAL_AUTHORIZED_RUN")
    except Pending as issue:
        return {"status":"PENDING_NO_NATIVE_START","scope":SCOPE,"reason":str(issue)},75
    except (AssertionError, OSError, KeyError, TypeError, ValueError, RuntimeError, subprocess.SubprocessError) as issue:
        return {"status":"REFUSED_PRESERVE","scope":SCOPE,"reason":str(issue)},2


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    result, status = main(sys.argv[1:])
    print(json.dumps(result, ensure_ascii=False))
    raise SystemExit(status)

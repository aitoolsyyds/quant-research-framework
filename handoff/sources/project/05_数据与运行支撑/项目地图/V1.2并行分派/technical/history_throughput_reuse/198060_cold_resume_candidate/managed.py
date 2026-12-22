"""Coordinator-only exact forward continuation of the original 198060 checkpoint."""
import argparse
import ast
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from recover import (CAP, FOLDER, HERE, ISSUER, LOCK, NATIVE, OUTPUT, PHASES, PLAN, SCOPE, PROJECT,
                     a_phase, b_phase, current_blocks, load, need, pin, preflight, read_guard, verify_ancestors)

PLAN_SHA = "51478ad334991dfa9740476ef5d1a28025f24aef455090e004692bcc0c620760"
OLD_SUPERVISOR = HERE.parents[1] / "resume_price265.py"
OLD_SUPERVISOR_SHA = "ac9d7ff7284154722bba9790e0009c3ab9168a3bb093df1251f3f04d125f7f72"
ATTEMPT = HERE / "attempt-001"
SLOT = HERE / "COORDINATOR_SLOT.json"
PIPE = PROJECT / "因子研究与量化选股/本地自动流水线_2026-12-03/scheduler_v2"
PYTHON = PROJECT / ".venv-qlib/bin/python"
DECISION = "CONTINUE_THE_26_MISSING_198060_2010_FROZEN_BLOCKS_THEN_ORIGINAL_B"
MAX_MINUTES = 50


def now():
    return datetime.now(timezone.utc)


def clock(value):
    date = datetime.fromisoformat(value)
    need(date.utcoffset() is not None, "AWARE_COORDINATOR_SLOT_CLOCK_REQUIRED")
    return date


def write(path, value):
    wire = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
    with path.open("xb") as stream:
        stream.write(wire)
        stream.flush()
        os.fsync(stream.fileno())
    return pin(path, wire)


def shared_identity(path=LOCK):
    info = path.lstat()
    need(path.resolve() == path and stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
         "EXACT_ORIGINAL_PRODUCTION_LOCK_PATH_AND_INODE")
    return {"path": str(path), "device": info.st_dev, "inode": info.st_ino}


def contract():
    ref, plan = load(PLAN)
    need(ref["sha256"] == PLAN_SHA and pin(OLD_SUPERVISOR)["sha256"] == OLD_SUPERVISOR_SHA, "SEALED_RECOVERY_CODE_OR_PLAN_DRIFT")
    body = {"scope": SCOPE, "native": NATIVE, "issuer_chat": ISSUER, "decision": DECISION,
            "attempt": str(ATTEMPT), "preflight": ref, "old_output": str(OUTPUT),
            "candidate_code": [pin(HERE / name) for name in ("managed.py", "recover.py")],
            "original_supervisor": pin(OLD_SUPERVISOR), "shared_lock": shared_identity(),
            "phase_stops": {name: list(span) for name, span in PHASES.items()}, "max_minutes": MAX_MINUTES}
    return body, plan


def verify_slot(binding, slot, moment):
    need(slot == binding | {key: slot[key] for key in ("start_at", "end_at")}, "EXACT_198060_COORDINATOR_SLOT_BINDING")
    early, late = map(clock, (slot["start_at"], slot["end_at"]))
    need(early <= moment < late and late-early <= timedelta(minutes=MAX_MINUTES), "EXPIRED_OR_OVERLONG_198060_SLOT")
    return late


def authorization(expected, *, first=False):
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ORIGINAL_COORDINATOR_CHAT_REQUIRED")
    binding, plan = contract()
    ref, slot = load(SLOT)
    need(ref["sha256"] == expected and SLOT.resolve() == SLOT, "EXACT_ORIGINAL_SLOT_SHA_REQUIRED")
    end = verify_slot(binding, slot, now())
    if first:
        verify_ancestors(plan, start=37)
    return ref, slot, plan, end


def original_phase(owner, deadline):
    source = OLD_SUPERVISOR.read_bytes()
    need(pin(OLD_SUPERVISOR, source)["sha256"] == OLD_SUPERVISOR_SHA, "ORIGINAL_PHASE_SOURCE_DRIFT")
    node = next(x for x in ast.parse(source).body if isinstance(x, ast.FunctionDef) and x.name == "phase")
    body = ast.get_source_segment(source.decode(), node)
    for old, new in (("time.monotonic() - start > 7200", "time.monotonic() - start > 7200 or now() >= deadline"),
                     ('[sys.executable, "-B", "-u"', '[sys.executable, "-I", "-B", "-u"')):
        need(body.count(old) == 1, "ORIGINAL_RESOURCE_PHASE_ADAPT_POINT_DRIFT")
        body = body.replace(old, new)
    sys.path.insert(0, str(PIPE))
    from processes import group_rss, process_identity
    env = globals() | {"RUN": owner, "evidence": SimpleNamespace(need=need), "now": now, "deadline": deadline,
                       "group_rss": group_rss, "process_identity": process_identity}
    exec(compile(body, str(OLD_SUPERVISOR), "exec"), env)
    return env["phase"]


def make_worker(owner):
    wrapper = owner / "recover.py"
    mode = (f"import sys\nsys.path.insert(0, {str(HERE)!r})\n"
            "from managed import worker\nworker(*sys.argv[1:])\n")
    with wrapper.open("x", encoding="utf-8") as stream:
        stream.write(mode)
    return pin(wrapper)


def worker(role, name):
    need(role in ("compute", "check") and name in PHASES
         and (role == "check") is (name == "B-001"), "198060_EXACT_PHASE_REQUIRED")
    request = load(ATTEMPT / "DISPATCH.json")[1]
    ref, slot, plan, _ = authorization(request["slot"]["sha256"])
    need(request["slot"] == ref and request["pid"] == os.getppid()
         and Path(sys.argv[0]).resolve() == ATTEMPT / "recover.py"
         and request["worker"] == pin(ATTEMPT / "recover.py"), "ACTUAL_PARENT_OR_PRIVATE_WORKER_MISMATCH")
    fd = int(os.environ["V12_PRICE265_SHARED_LOCK_FD"])
    stat_fd = os.fstat(fd)
    lease = slot["shared_lock"]
    need((stat_fd.st_dev, stat_fd.st_ino) == (lease["device"], lease["inode"]), "WRONG_INHERITED_SHARED_INODE")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    read_guard(plan, (ATTEMPT, OUTPUT) if role == "compute" else (ATTEMPT,))
    result = a_phase(plan, name) if role == "compute" else b_phase(plan)
    write(ATTEMPT / f"{name}.json", {"pid": os.getpid(), "parent": os.getppid(), "mode": role, "phase": name,
                                    "scope": SCOPE, "result": result, "formal_credit": 0})


def read_phase(owner, name, mode):
    place = owner / "native" / name
    launch, start = load(place / f"{mode}.launch.json")
    wait, stop = load(place / f"{mode}.exit.json")
    ref, report = load(owner / f"{name}.json")
    need(start["pid"] == stop["pid"] == report["pid"] and start["identity"] == stop["identity"]
         and stop["source"] == "OWN_SUBPROCESS_WAIT" and type(stop["native_exit"]) is int and stop["native_exit"] == 0
         and stop["reason"] is None and report["scope"] == SCOPE and report["phase"] == name
         and report["mode"] == mode and report["parent"] == os.getpid(), "198060_ACTUAL_PHASE_EXIT_REQUIRED")
    return {"phase": name, "mode": mode, "launch": launch, "wait": wait, "report": ref}


def dispatch(expected):
    slot_ref, slot, plan, end = authorization(expected, first=True)
    need(Path(sys.executable) == PYTHON and not ATTEMPT.exists(), "198060_NEW_UNIQUE_OWNER_AND_ORIGINAL_PYTHON")
    # The actual exclusive inode is held only after the initial authorize and exact ancestry checks.
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as lease:
        info = os.fstat(lease.fileno())
        need((info.st_dev, info.st_ino) == (slot["shared_lock"]["device"], slot["shared_lock"]["inode"]),
             "ORIGINAL_PRODUCTION_INODE_REPLACED")
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        need(authorization(expected, first=True)[:2] == (slot_ref, slot), "SIGNED_CONTRACT_DRIFT_AFTER_LEASE")
        ATTEMPT.mkdir()
        (ATTEMPT / "tmp").mkdir()
        runner = make_worker(ATTEMPT)
        intent = write(ATTEMPT / "DISPATCH.json", {"source": "ORIGINAL_COORDINATOR_LEASE_AND_PHASE_SUPERVISION",
                       "pid": os.getpid(), "at": now().isoformat(), "slot": slot_ref, "worker": runner,
                       "shared_lock": slot["shared_lock"], "first_prefix_blocks": 37})
        phase = original_phase(ATTEMPT, end)
        proven = []
        for name, (start, stop) in PHASES.items():
            need(now() < end, "EXPIRED_198060_BEFORE_NATIVE_PHASE")
            verify_ancestors(plan, start=start)
            mode = "check" if name == "B-001" else "compute"
            phase(lease, mode, name)
            verify_ancestors(plan, start=stop)
            proven.append(read_phase(ATTEMPT, name, mode))
    return write(ATTEMPT / "RESULT.json", {"status": "RECOVERED_198060_RETAINED_37_AND_ORIGINAL_B_PASSED",
                 "scope": SCOPE, "old_blocks": 37, "new_blocks": 26, "total_keys": 79632, "frozen_b_samples": 0,
                 "native_phases": proven, "dispatch": intent, "shared_lock": slot["shared_lock"],
                 "descriptor_closed": True, "ready": pin(OUTPUT / "READY.json"), "formal_credit": 0})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("slot-template", "dispatch"))
    cli.add_argument("--slot-sha256")
    arg = cli.parse_args()
    if arg.mode == "slot-template":
        binding, _ = contract()
        need(not ATTEMPT.exists() and not SLOT.exists(), "PRESERVE_EXISTING_198060_OWNER_OR_SLOT")
        need(preflight()["old_blocks"] == list(range(248, 103, -4)), "MISSING_ORIGINAL_PREFIX")
        result = {"status": "TEMPLATE_ONLY_NO_PRODUCTION_OR_AUTHORIZATION", "required_fields": binding,
                  "coordinator_adds": ["start_at", "end_at"]}
    else:
        need(arg.slot_sha256 and len(arg.slot_sha256) == 64, "EXACT_ORIGINAL_SIGNED_SLOT_SHA_REQUIRED")
        result = dispatch(arg.slot_sha256)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    try:
        main()
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_OR_PRESERVE_ACTUAL_ATTEMPT", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)

"""Exercise the inherited dispatcher and exclusive reacquire with a disposable owner."""
from contextlib import redirect_stdout
from io import StringIO
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import managed as gate


def inherit(ns, name, **values):
    fn = ns[name]
    return gate.rebind(fn, fn.__globals__ | values)


def file(path, value):
    path.write_text(json.dumps(value))
    return gate.staged_source.pin(path)


def mark(call, message):
    try:
        call()
    except (ValueError, BlockingIOError) as issue:
        gate.need(message in str(issue), "PRIVATE_UNEXPECTED_ERROR:" + str(issue))
    else:
        raise ValueError("PRIVATE_UNEXPECTED_SUCCESS:" + message)


def audit(folder):
    def guard(event, args):
        if event.startswith("socket."):
            raise ValueError("PRIVATE_NO_NETWORK")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            p = Path(os.fsdecode(args[0])).resolve()
            if p == gate.staged_source.LOCK:
                raise ValueError("PRIVATE_PRODUCTION_LOCK_OPEN_FORBIDDEN")
            if args[2] & gate.staged_source.WRITE and not p.is_relative_to(folder) and p != Path(os.devnull):
                raise ValueError("PRIVATE_WRITE_OUTSIDE_FIXTURE")
        if event == "subprocess.Popen":
            argv = args[1]
            path = Path(argv[0])
            native_status_only = path.name in {"ps", "lsof"} or argv in (
                ["/usr/sbin/sysctl", "-n", "hw.memsize"], ["/usr/bin/memory_pressure", "-Q"])
            disposable_worker = (argv[:3] == [sys.executable, "-B", "-u"]
                                 and len(argv) > 4 and Path(argv[3]).is_relative_to(folder) and argv[4] in {"run", "child"})
            gate.need(native_status_only or disposable_worker, "PRIVATE_UNEXPECTED_CHILD_COMMAND")
    return guard


def approval_windows(ns):
    start = datetime(2026, 12, 8, 17, tzinfo=timezone.utc)
    sref = {"path": "/private/STAGING.json", "bytes": 1, "sha256": "mock"}
    saved = dict(predecessors={"cross_release_at": start.isoformat()}, shared_lock={"inode": 71},
                 baseline={"fiscal_transaction_files": {}, "task_identity": "fixture"})
    draft = ns["order_binding"](saved, sref) | {
        "issuer_chat": ns["predecessor"].ISSUER, "status": "RELEASED_FOR_THIS_SCOPE",
        "start_at": start.isoformat(), "end_at": (start + timedelta(minutes=10)).isoformat()}
    verify = ns["check_order"]
    verify(draft, saved, sref, now=(start + timedelta(seconds=1)).isoformat())
    verify(draft, saved, sref, admitted_at=(start + timedelta(seconds=2)).isoformat())
    mark(lambda: verify(draft, saved, sref, now=(start - timedelta(seconds=1)).isoformat()),
         "CONTROLLER_WINDOW_NOT_CURRENT")
    mark(lambda: verify(draft, saved, sref, now=(start + timedelta(minutes=10)).isoformat()),
         "CONTROLLER_WINDOW_NOT_CURRENT")
    too_long = draft | {"end_at": (start + timedelta(minutes=11)).isoformat()}
    mark(lambda: verify(too_long, saved, sref, now=start.isoformat()),
         "WAVE23_APPROVAL_WINDOW_EXCEEDS_TEN_MINUTES")
    early = draft | {"start_at": (start - timedelta(seconds=1)).isoformat()}
    mark(lambda: verify(early, saved, sref, now=start.isoformat()), "CONTROLLER_WINDOW_NOT_CURRENT")
    mark(lambda: verify(draft | {"issuer_chat": "fixture-wrong-issuer"}, saved, sref, now=start.isoformat()),
         "CONTROLLER_ORDER_NOT_AUTHORIZED")
    wrong = draft | {"queue_order": [gate.SCOPE]}
    mark(lambda: verify(wrong, saved, sref, now=start.isoformat()), "WRONG_ORDER_PREDECESSOR")
    return {"tested": 8, "earliest": "technical_both_complete", "duration_minutes": 10,
            "historical_admission_uses_original_clock": True}


def dispatch(ns, folder, code):
    home = folder / f"native-{code}"
    home.mkdir()
    board = home / "controller_launch"
    stub = home / "stub.py"
    stub.write_text(f"import sys, time\nassert sys.argv[1] == 'run'\ntime.sleep(0.25)\nsys.exit({code})\n")
    stage = file(home / "STAGING.json", {"scope": gate.SCOPE})
    order = file(home / "CONTROLLER_ORDER.json", {"scope": gate.SCOPE})
    native = inherit(ns, "dispatch", BOARD=board, CODE=stub,
                     pre_admission=lambda *_: ({}, stage, {}, order),
                     save=inherit(ns, "save", HOME=home))
    with redirect_stdout(StringIO()):
        result = native(stage["sha256"], order["sha256"])
    gate.need(result == code, "PRIVATE_NATIVE_EXIT_UNEXPECTED")
    before = set(home.rglob("*"))
    ref, wait = gate.saved_parent(board, stub, Path(sys.executable), stage, order, ns["A"].process_identity)
    second, _ = gate.saved_parent(board, stub, Path(sys.executable), stage, order, ns["A"].process_identity)
    gate.need(ref == second and wait["native_exit"] == code and set(home.rglob("*")) == before,
              "PRIVATE_REENTRY_TOUCHED_EXISTING_OWNER")
    mark(lambda: gate.saved_parent(board, stub, Path(sys.executable), stage, order | {"sha256": "bad"},
                                  ns["A"].process_identity), "WAVE23_ACTUAL_PARENT_CUSTODY_MISMATCH")
    mark(lambda: gate.saved_parent(board, stub, Path(sys.executable), stage, order,
                                  lambda pid: tuple(gate.bound(wait["launch"])["identity"])),
         "WAVE23_ACTUAL_PARENT_CUSTODY_MISMATCH")
    return home, board, ref



def original_phases(ns, folder):
    owner = folder / "phase-fixture"
    owner.mkdir()
    lock = folder / "phase-fixture.lock"
    lock.write_text("")
    stub = owner / "native.py"
    stub.write_text(
        "import fcntl, json, os, sys, time\n"
        "from pathlib import Path\n"
        "verb, phase, fd, _ = sys.argv[1:]\n"
        "assert verb == 'child' and 'CODEX_THREAD_ID' not in os.environ\n"
        "with os.fdopen(int(fd), 'rb') as lease:\n"
        "    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "    st = os.fstat(lease.fileno())\n"
        "    time.sleep(0.12)\n"
        "    with Path(__file__).with_name(phase + '.fixture_inode.json').open('x') as out:\n"
        "        json.dump([st.st_dev, st.st_ino, os.getpid(), os.getppid()], out)\n")
    supervisor = ns["load"]("_wave23_private_original_supervisor", ns["SUPERVISOR"],
                            ns["PINNED_CODE"][ns["SUPERVISOR"]])
    supervisor.RUN, supervisor.CODE = owner, stub
    identities, waits = [], []
    with lock.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        inode = os.fstat(held.fileno())
        for phase in ("compute", "check"):
            with redirect_stdout(StringIO()):
                outcome = supervisor.launch(phase, held, "fixture-stage")
            wait = gate.staged_source.read(owner / f"{phase}.exit.json")
            identity = gate.staged_source.read(owner / f"{phase}.fixture_inode.json")
            gate.need(outcome == wait["exit_code"] == 0 and wait["source"] == "OWN_SUBPROCESS_WAIT"
                      and identity == [inode.st_dev, inode.st_ino, wait["pid"], os.getpid()],
                      "PRIVATE_PHASE_WAIT_OR_INHERITED_DESCRIPTOR_DRIFT")
            identities.append(identity)
            waits.append(wait)
    gate.need(identities[0][2] != identities[1][2], "PRIVATE_PHASE_PID_NOT_UNIQUE")
    gate.readiness.ordered(waits[0]["at"], waits[1]["at"])
    return {"actual_original_supervisor_exits": [0, 0], "same_inherited_descriptor": True,
            "unique_real_child_pids": True, "child_env_is_sanitized": True}

def release(ns, folder, board, wait_ref):
    path = folder / "fixture.lock"
    path.write_text("")
    # Copy the original clock and independent file functions without changing globals.
    heavy = SimpleNamespace(HEAVY=path, now=ns["A"].now)

    def lock_ref():
        stat = path.stat()
        return {"path": str(path), "device": stat.st_dev, "inode": stat.st_ino}

    verification = file(folder / "PRIVATE_VERIFICATION_STUB.json", {"fixture": True})
    proof = {"parent_actual_wait": wait_ref, "production_verification": verification,
             "published_under_same_inode": lock_ref()}
    fn = inherit(ns, "controller_release", A=heavy, R=SimpleNamespace(lock_ref=lock_ref),
                 BOARD=board, terminal_readback=lambda: proof,
                 resources=lambda: {"open_descriptor_pids": []}, save=inherit(ns, "save", HOME=folder))
    with path.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        mark(fn, "Resource temporarily unavailable")
    actual = fn()
    ready = board / "SAME_INODE_RELEASE.json"
    gate.need(gate.observed_release(ready, proof) == actual, "PRIVATE_RELEASE_REENTRY_DRIFT")
    with path.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    proof["published_under_same_inode"] = proof["published_under_same_inode"] | {
        "inode": proof["published_under_same_inode"]["inode"] + 1}
    mark(lambda: gate.observed_release(ready, proof), "WAVE23_RELEASE_NOT_OF_THE_SAME_REAL_ATTEMPT")
    return {"foreign_holder_refused": True, "actual_reacquired_and_closed": True,
            "wrong_inode_refused": True, "repeated_readback_identical": True}


def run(folder):
    sys.addaudithook(audit(folder))
    ns = gate.runtime()
    gate.need((ns["HOME"], ns["RUN"], ns["OUT"], ns["STAGING"], ns["SCOPE"]) ==
              (gate.HOME, gate.RUN, gate.OUT, gate.STAGING, gate.SCOPE), "WAVE23_ORIGINAL_A_B_PATHS_MISMATCH")
    gates = approval_windows(ns)
    _, board, wait = dispatch(ns, folder, 0)
    _, failed, failed_wait = dispatch(ns, folder, 13)
    inherited_phases = original_phases(ns, folder)
    closure = release(ns, folder, board, wait)
    gate.need(gate.bound(failed_wait)["native_exit"] == 13 and not (failed / "SAME_INODE_RELEASE.json").exists(),
              "PRIVATE_FAILED_OWNER_CLOSED_AS_SUCCESS")
    partial = folder / "partial"
    partial.mkdir()
    mark(lambda: gate.saved_parent(partial, Path(sys.executable), Path(sys.executable), {}, {}, lambda _: None),
         "ACTUAL_PARENT_WAIT_MISSING_PRESERVE_ATTEMPT")
    return {"status": "PASS_WAVE23_MANAGED_PRIVATE", "orders": gates,
            "actual_parent_wait_exit_codes": [0, 13], "actual_parent_reentry_read_only": True,
            "partial_attempt_preserved": True, "original_phases_private": inherited_phases,
            "actual_lock_handoff_private": closure,
            "opened_production_lock": False, "production_dispatch": False, "formal_write": False}


if __name__ == "__main__":
    with TemporaryDirectory(dir=gate.HERE, prefix="managed-private-") as tmp:
        output = run(Path(tmp).resolve())
    print(json.dumps(output, indent=2))

"""A single original 195372 lane with inherited lease and genuinely waited supervision."""
import argparse
import ast
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import future as F
import predecessor as P

S = F._side.S
PY = P.PROJECT / ".venv-qlib/bin/python"
ENTRY = HERE / "controller.py"
SOURCE = P.LANES / "monthly/wave32_candidate/moderator_follow_candidate/follow.py"
SOURCE_SHA = "680e9a670bf21a020e7f440f92e0c3c973f523db3bd7db4d0a398475aee78dae"
ATTEMPT = HERE / "attempt-001"
BOARD = ATTEMPT / "controller_launch"
OWNER = ATTEMPT / "2012-195372"
SLOT = ATTEMPT / "SLOT.json"
LOCK = P.LOCK
ISSUER = F.ISSUER
SCOPE = "tech265.44.2012.195372"
need, pin, read, exact, timestamp, Pending = P.need, P.pin, P.read, P.exact, P.timestamp, P.Pending


def now():
    return datetime.now(timezone.utc)


def borrowed(name, **extra):
    raw = S.sealed_source(SOURCE, SOURCE_SHA)
    node, = (n for n in ast.parse(raw).body if isinstance(n, ast.FunctionDef) and n.name == name)
    scope = globals() | extra
    exec(compile(ast.Module([node], type_ignores=[]), str(SOURCE), "exec"), scope)
    return scope[name]


publish_bytes = borrowed("publish_bytes")
publish = borrowed("publish", publish_bytes=publish_bytes)
release_once = borrowed("release_once", REAL_LOCK=LOCK)


def coordinator():
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER and __debug__, "ONLY_ORIGINAL_CONTROLLER_CHAT_CAN_USE_PRODUCTION_MODE")


def host_ready():
    pressure = subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"], text=True, timeout=4).strip()
    if pressure != "1" or shutil.disk_usage(HERE).free < (8 << 30) + (256 << 20):
        raise Pending("WAITING_FOR_ORIGINAL_SINGLE_LANE_HOST_CAPACITY")


def settings():
    preceding = P.predecessor()
    contract, plan = F.expected_contract("2012")
    F.check_state(plan, complete=False)
    need(plan["scope"] == SCOPE and plan["old_offsets"] == list(range(248, 4, -4)) and plan["missing_offsets"] == [4, 0]
         and plan["old_keys"] == 76472 and plan["frozen_observation_keys"] == 79000,
         "EXACT_61_PLUS_TWO_ORIGINAL_195372_SCOPE")
    host_ready()
    return {"decision": "ORIGINAL_195372_2012_SINGLE_COLD_RESUME_AFTER_WAVE27", "issuer": ISSUER, "scope": SCOPE,
            "attempt": ATTEMPT.name, "entry": pin(ENTRY), "native_lane": pin(HERE / "future.py"),
            "predecessor_verifier": pin(HERE / "predecessor.py"), "original_release_mechanism": pin(SOURCE),
            "predecessor": preceding, "binding": contract, "maximum_minutes": 30, "formal_credit": 0}


def slot(digest, *, live):
    coordinator()
    ref = pin(SLOT)
    need(ref["sha256"] == digest, "EXACT_NEW_195372_SLOT_REQUIRED")
    signed = exact(ref, SLOT)
    fields = settings() if live else {k: v for k, v in signed.items() if k not in ("start_at", "end_at")}
    need(signed == fields | {k:signed[k] for k in ("start_at", "end_at")} and signed["entry"] == pin(ENTRY)
         and signed["native_lane"] == pin(HERE / "future.py") and signed["issuer"] == ISSUER and signed["scope"] == SCOPE
         and signed["attempt"] == ATTEMPT.name and signed["predecessor"]["shared_inode"] == P.inode(),
         "195372_SLOT_CHANGED_OR_WRONG_INODE")
    start, end = timestamp(signed["start_at"]), timestamp(signed["end_at"])
    need(timestamp(signed["predecessor"]["minimum_new_slot_start"]) <= start < end <= start + timedelta(minutes=30),
         "195372_SLOT_MUST_FOLLOW_LATEST_WAVE27_FORMAL_AND_RELEASE")
    if live:
        need(start <= now() < end, "195372_COLD_RESUME_SLOT_NOT_ACTIVE")
    return ref, signed


def descriptor(fd, expected):
    st = os.fstat(fd)
    need({"path": str(LOCK), "device": st.st_dev, "inode": st.st_ino} == expected,
         "EXACT_INHERITED_195372_HEAVY_LEASE_REQUIRED")


def command(mode, *args):
    return [str(PY), "-I", "-B", "-u", str(ENTRY), mode, *args]


def native(digest, fd):
    ref, signed = slot(digest, live=True)
    descriptor(fd, signed["predecessor"]["shared_inode"])
    launch_path = BOARD / "LAUNCH.json"
    deadline = time.monotonic() + 8
    while not launch_path.is_file() and time.monotonic() < deadline:
        time.sleep(.02)
    launch = read(launch_path)
    need(launch["pid"] == os.getpid() and launch["dispatcher_pid"] == os.getppid()
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == SCOPE
         and launch["argv"] == command("native-child", "--slot-sha256", digest, "--lease-fd", str(fd))
         and launch["slot"] == ref and launch["inherited_lease"] == signed["predecessor"]["shared_inode"],
         "195372_NATIVE_CHILD_MUST_BE_ACTUALLY_LAUNCHED_BY_THE_CONTROLLER")
    # The existing original supervision path checks the current held inherited
    # descriptor and runs its unchanged original A and B resource phases.
    with os.fdopen(os.dup(fd), "rb") as lease:
        result = F.supervise_lane(OWNER, "2012", lease, timestamp(signed["start_at"]), timestamp(signed["end_at"]))
    return {"status": "ORIGINAL_195372_A_AND_B_COMPLETED", "scope": SCOPE, "slot": ref, "lane_result": result,
            "lease": signed["predecessor"]["shared_inode"], "formal_credit": 0}


def attach(digest, fd):
    ref, signed = slot(digest, live=True)
    descriptor(fd, signed["predecessor"]["shared_inode"])
    need(not OWNER.exists() and not os.path.lexists(BOARD), "PRESERVE_EXISTING_195372_NATIVE_ATTEMPT")
    BOARD.mkdir()
    argv = command("native-child", "--slot-sha256", digest, "--lease-fd", str(fd))
    stdout, stderr = BOARD / "native.stdout", BOARD / "native.stderr"
    with stdout.open("xb") as out, stderr.open("xb") as err:
        with subprocess.Popen(argv, cwd=P.PROJECT, stdout=out, stderr=err, pass_fds=(fd,), start_new_session=True) as child:
            launch = publish(BOARD / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid, "scope": SCOPE,
                "argv": argv, "slot": ref, "inherited_lease": signed["predecessor"]["shared_inode"],
                "dispatcher_pid": os.getpid(), "cwd": str(P.PROJECT), "at": now().isoformat()})
            code = child.wait()
    waited = publish(BOARD / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "scope": SCOPE, "launch": launch,
                     "native_exit": code, "stdout": pin(stdout), "stderr": pin(stderr), "at": now().isoformat()})
    if code != 0:
        return {"status": "ACTUAL_195372_NATIVE_FAILURE_PRESERVED", "wait": waited, "actual_exit": code, "formal_credit": 0}, code
    body = read(stdout)
    need(body["status"] == "ORIGINAL_195372_A_AND_B_COMPLETED" and body["scope"] == SCOPE and body["slot"] == ref
         and body["lane_result"] == pin(OWNER / "LANE_RESULT.json") and body["lease"] == signed["predecessor"]["shared_inode"],
         "ORIGINAL_195372_NATIVE_RESULT_DRIFT")
    result = publish(BOARD / "RESULT.json", body)
    return {"status": "ACTUAL_195372_NATIVE_PARENT_PREPARED_FOR_RELEASE", "wait": waited, "result": result, "formal_credit": 0}, 0


def close(digest):
    slot_ref, signed = slot(digest, live=False)
    wait_path = BOARD / "WAIT.json"
    if not wait_path.is_file():
        raise Pending("WAIT_FOR_ACTUAL_195372_PARENT")
    wait_ref, wait = pin(wait_path), read(wait_path)
    launch = exact(wait["launch"], BOARD / "LAUNCH.json")
    P.stream_refs(wait, BOARD / "native.stdout", BOARD / "native.stderr")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and wait["pid"] == launch["pid"] and wait["scope"] == launch["scope"] == SCOPE
         and launch["slot"] == slot_ref and launch["cwd"] == str(P.PROJECT) and type(wait["native_exit"]) is int,
         "EXACT_ACTUAL_195372_SUPERVISOR_REQUIRED")
    P.order(launch["at"], wait["at"])
    note = {"formal_credit": 0, "actual_195372_parent": wait_ref, "actual_parent_exit": wait["native_exit"]}
    if wait["native_exit"] != 0:
        # Preserve the failed lane and still allow proven lease closure.
        terminal = {"status": "ACTUAL_195372_FAILED_PRESERVE", "scope": SCOPE, "slot": slot_ref,
                    "parent": wait_ref, "actual_exit": wait["native_exit"], "formal_credit": 0}
        result = publish(BOARD / "RESULT.json", terminal)
        code = wait["native_exit"]
    else:
        terminal = read(BOARD / "native.stdout")
        need(terminal["scope"] == SCOPE and terminal["slot"] == slot_ref
             and terminal["status"] == "ORIGINAL_195372_A_AND_B_COMPLETED", "EXACT_SUCCESSFUL_NATIVE_REPORT_REQUIRED")
        result = publish(BOARD / "RESULT.json", terminal)
        lane = exact(terminal["lane_result"], OWNER / "LANE_RESULT.json")
        _, plan = F.expected_contract("2012")
        F.check_state(plan, complete=True)
        phases = [F.validate_wait(OWNER, role, phase, plan, expected_parent=wait["pid"])
                  for role, phase in (("compute", "A-001"), ("check", "B-001"))]
        acceleration = read(OWNER / "SIDECAR_READBACK_A.json")
        need(lane["actual"] == phases and lane["status"] == "ACTUAL_ORIGINAL_A_AND_B_PASSED"
             and (lane["keys"], lane["frozen_numeric_samples"]) == (79000, 0)
             and acceleration["authority"] == signed["binding"]["sidecar_authority"]
             and acceleration["formal_credit"] == 0, "EXACT_ORIGINAL_A_B_SCOPE_AND_REPLAY_READBACK")
        note |= {"native_original_AB": phases, "native_scope_keys": 79000, "new_keys": 2528, "original_numeric_samples": 0,
                 "sidecar_A_readback": pin(OWNER / "SIDECAR_READBACK_A.json")}
        code = 0
    held = signed["predecessor"]["shared_inode"]
    release = release_once(BOARD, wait_ref, result, {"lock": held["path"], "device": held["device"], "inode": held["inode"]}, lock=LOCK, budget=10)
    final = note | {"status": "ACTUAL_195372_PARENT_AND_ORIGINAL_AB_SAME_INODE_CLOSED" if not code else
                     "ACTUAL_195372_FAILURE_PRESERVED_SAME_INODE_CLOSED", "native_result": result, "same_inode_release": release,
                     "scope": SCOPE, "slot": slot_ref}
    publish(BOARD / "FINAL_READBACK.json", final)
    return final, code


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("preview", "attach", "native-child", "close"))
    cli.add_argument("--slot-sha256")
    cli.add_argument("--lease-fd", type=int)
    args = cli.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ISOLATED_LANE_INVOCATION")
    if args.mode == "preview":
        need(args.slot_sha256 is None and args.lease_fd is None, "PREVIEW_CANNOT_RECEIVE_PRODUCTION_LEASE")
        if os.path.lexists(SLOT) or os.path.lexists(OWNER) or os.path.lexists(BOARD):
            raise Pending("EXISTING_195372_ATTEMPT_OR_SLOT_PRESERVED")
        return {"status": "UNSIGNED_195372_FUTURE_SLOT_FIELDS", "slot_fields": settings(), "formal_credit": 0}, 0
    need(args.slot_sha256 and len(args.slot_sha256) == 64, "EXACT_195372_SLOT_SHA_REQUIRED")
    if args.mode == "close":
        need(args.lease_fd is None, "RELEASE_ONLY_AFTER_THE_ORIGINAL_CONTROLLER_CLOSED_ITS_DESCRIPTOR")
        return close(args.slot_sha256)
    need(args.lease_fd is not None and args.lease_fd >= 3, "INHERITED_ORIGINAL_CONTROLLER_FD_REQUIRED")
    if args.mode == "native-child":
        return native(args.slot_sha256, args.lease_fd), 0
    return attach(args.slot_sha256, args.lease_fd)


if __name__ == "__main__":
    try:
        answer, code = main()
    except Pending as error:
        answer, code = {"status": "WAIT_195372_READONLY_NO_SLOT", "reason": str(error), "formal_credit": 0}, 75
    except (ValueError, OSError, KeyError, AssertionError, TypeError, subprocess.SubprocessError) as error:
        answer, code = {"status": "195372_REFUSAL_PRESERVED", "reason": str(error), "formal_credit": 0}, 1
    print(json.dumps(answer, ensure_ascii=False, indent=2))
    raise SystemExit(code)

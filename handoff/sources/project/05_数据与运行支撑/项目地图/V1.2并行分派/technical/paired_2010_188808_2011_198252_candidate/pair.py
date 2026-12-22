"""Attach two existing PRICE265 supervisors to one already-held lease."""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ENTRY = Path(__file__).resolve()
T10 = HERE.parent / "history_throughput_reuse/188808_bucket08_cold_resume_candidate"
T11 = HERE.parent / "next_2011_198252_readonly_recovery_candidate"
RUN10 = T10 / "run_original.py"
RUN11 = T11 / "future.py"
LOCK = HERE.parent.parent / "v12-heavy.lock"
ORDER = "CONTINUE_2010_188808_AND_2011_198252_ON_ONE_INHERITED_LEASE"
SCOPES = {"188808": "tech265.8.2010.188808", "198252": "tech265.44.2011.198252"}
PINS = {
    RUN10: "c26e02e2b6826ee9994dfbd44d7491ae3a5b80a1f13fd7c668c6b38b6593a74c",
    T10 / "read_checkpoint.py": "89e038cb90dd95eab8b2a36283c3dc495b3ce46597e658668075097a92855c5a",
    T10 / "INSPECT_002.json": "a8e7af2feb2dc39597196cc60daf4cc0a47b4737b04d88f0ae56efdc8d8713ef",
    RUN11: "148a75bd59dd1870a640a718e0eaa4df113ca8e96bf9eade6b00c04c96c159c5",
    T11 / "MANAGED_RELEASE.json": "6a70bb0f75935027213578bc131007c6bb0ca6b18549734c3b7f378a1e3f71e7",
}


def module(path, name):
    spec = spec_from_file_location(name, path)
    result = module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


if sha256(RUN11.read_bytes()).hexdigest() != PINS[RUN11]:
    raise ValueError("ORIGINAL_2011_LANE_SOURCE_DRIFT")
L11 = module(RUN11, "_pair_original_2011")
R, write = L11.R, L11.original.write
sys.path.insert(0, str(R.FACTOR / "本地自动流水线_2026-12-03/scheduler_v2"))
from processes import process_identity


def now():
    return datetime.now(timezone.utc)


def source_pins():
    pins = []
    for path, digest in PINS.items():
        ref = R.pin(path)
        R.need(ref["sha256"] == digest, "ORIGINAL_LANE_SOURCE_DRIFT:" + path.name)
        pins.append(ref)
    return [R.pin(ENTRY), *pins]


def original_2010():
    sys.path.insert(0, str(T10))
    return module(RUN10, "_pair_original_2010")


def pristine():
    L11.check_unaccepted()
    L11.original.check_state(L11.contract("2011")[1], complete=False)
    native = original_2010()
    native.verify_checkpoint(native.plan(), complete=False)
    R.need(not (native.OWNER / "CHECK_188808.json").exists(), "188808_ALREADY_ORIGINALLY_VERIFIED")


def attempt_path(name):
    R.need(re.fullmatch(r"attempt-[0-9]{3}", name) and name != "attempt-000", "EXACT_NUMBERED_ATTEMPT_REQUIRED")
    return HERE / name


def fields(name):
    attempt_path(name)
    predecessor = L11.predecessor()
    return {"decision": ORDER, "issuer": L11.original.ISSUER, "attempt": name, "scopes": SCOPES,
            "predecessor": predecessor, "sources": source_pins(),
            "maximum_minutes": 30, "combined_worker_rss_cap": 2 << 30}


def slot(name, digest, fd=None):
    path = attempt_path(name) / "SLOT.json"
    ref, raw = R.exact(path)
    doc = json.loads(raw)
    R.need(path.resolve() == path and ref["sha256"] == digest and os.environ.get("CODEX_THREAD_ID") == L11.original.ISSUER,
           "EXACT_COORDINATOR_AND_SLOT_REQUIRED")
    need = fields(name)
    start, end = (L11.stamp(doc[k]) for k in ("start_at", "end_at"))
    r11 = T11 / name / "ORDER.json"
    lane11 = R.pin(r11)
    R.need(r11.resolve() == r11 and doc == need | {"start_at": doc["start_at"], "end_at": doc["end_at"], "lane11_order": lane11}
           and R.read(r11) == L11.order_contract(name) | {"start_at": doc["start_at"], "end_at": doc["end_at"]}
           and L11.stamp(need["predecessor"]["formal_at"]) <= start < end <= start + timedelta(minutes=30),
           "SIGNED_COMMON_SCOPE_WINDOW_OR_2011_ORDER_CHANGED")
    if fd is not None:
        st, lock = os.fstat(fd), LOCK.lstat()
        R.need(LOCK.resolve() == LOCK and (st.st_dev, st.st_ino) == (lock.st_dev, lock.st_ino)
               and need["predecessor"]["lease"] == {"path": str(LOCK), "device": st.st_dev, "inode": st.st_ino}
               and start <= now() < end, "SAME_INHERITED_PRODUCTION_INODE_OR_ACTIVE_WINDOW_REQUIRED")
    return ref, doc


def supervise(home, fd, commands):
    """Wait for every successfully spawned parent, including after a sibling fails."""
    inode = os.fstat(fd)
    started, waits = {}, {}
    try:
        for key, command in commands.items():
            lane = home / key
            lane.mkdir()
            with (lane / "stdout.log").open("xb") as out, (lane / "stderr.log").open("xb") as err:
                try:
                    child = subprocess.Popen(command, stdout=out, stderr=err, pass_fds=(fd,), start_new_session=True)
                except OSError as error:
                    waits[key] = write(lane / "WAIT.json", {"source": "SUBPROCESS_SPAWN_ERROR", "error": str(error),
                                                          "lane": key, "at": now().isoformat()})
                    continue
            started[key] = (child, lane)
            write(lane / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "lane": key, "pid": child.pid,
                                         "identity": process_identity(child.pid), "argv": command, "parent": os.getpid(),
                                         "inode": [inode.st_dev, inode.st_ino], "at": now().isoformat()})
        while any(key not in waits for key in started):
            for key, (child, lane) in started.items():
                if key not in waits and child.poll() is not None:
                    waits[key] = record_wait(key, child, lane)
            if any(key not in waits for key in started):
                time.sleep(.05)
    finally:
        for key, (child, _) in started.items():
            if key not in waits:
                child.wait()
        for key, (child, lane) in started.items():
            if key not in waits and not (lane / "WAIT.json").exists():
                waits[key] = record_wait(key, child, lane)
    return waits


def record_wait(key, child, lane):
    code = child.wait()
    return write(lane / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "lane": key, "native_exit": code,
        "pid": child.pid, "launch": R.pin(lane / "LAUNCH.json"), "stdout": R.pin(lane / "stdout.log"),
        "stderr": R.pin(lane / "stderr.log"), "at": now().isoformat()})


def lane10(name, digest, fd):
    _, doc = slot(name, digest, fd)
    launch_path = attempt_path(name) / "RUN/188808/LAUNCH.json"
    end = time.monotonic() + 8
    while not launch_path.is_file() and time.monotonic() < end:
        time.sleep(.025)
    launch = R.read(launch_path)
    R.need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == os.getpid()
           and launch["parent"] == os.getppid() and launch["lane"] == "188808"
           and launch["inode"] == [doc["predecessor"]["lease"][k] for k in ("device", "inode")],
           "ACTUAL_PAIRED_2010_PARENT_REQUIRED")
    with os.fdopen(os.dup(fd), "rb") as lease:
        return original_2010().supervise(T10 / name, lease, L11.stamp(doc["start_at"]), L11.stamp(doc["end_at"]))


def run(name, digest, fd):
    ref, doc = slot(name, digest, fd)
    pristine()
    R.need(not (T10 / name).exists() and not (T11 / name / L11.JOB).exists(), "PRESERVE_EXISTING_ORIGINAL_LANE")
    # Each frozen lane retains its independent 1 GiB resource supervisor.
    pressure = subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                                       text=True, timeout=5).strip()
    R.need(pressure == "1" and shutil.disk_usage(HERE).free >= (8 << 30) + 2 * (256 << 20),
           "DUAL_PARENT_HOST_PRESSURE_OR_DISK_BUDGET")
    workspace = attempt_path(name) / "RUN"
    workspace.mkdir()
    home = {"188808": T10 / name, "198252": T11 / name / L11.JOB}
    base = [sys.executable, "-I", "-B", "-u"]
    flag = ["--attempt", name, "--lease-fd", str(fd)]
    commands = {"188808": base + [str(ENTRY), "lane-188808", *flag, "--slot-sha256", digest],
                "198252": base + [str(RUN11), "attach", *flag, "--order-sha256", doc["lane11_order"]["sha256"]]}
    waits = supervise(workspace, fd, commands)
    lanes = {}
    for key, path in home.items():
        w = R.read(Path(waits[key]["path"]))
        child_end = {}
        for phase, attempt in (("compute", "A-001"), ("check", "B-001")):
            terminal = path / "native" / attempt / f"{phase}.exit.json"
            if terminal.is_file():
                child_end[phase] = R.pin(terminal)
        report = path / "LANE_RESULT.json"
        expected = {"188808": "ACTUAL_188808_ORIGINAL_A_B_PASSED", "198252": "ACTUAL_ORIGINAL_A_AND_B_PASSED"}[key]
        success = (type(w.get("native_exit")) is int and w["native_exit"] == 0 and report.is_file()
                   and R.read(report)["status"] == expected and len(child_end) == 2
                   and all(R.read(Path(p["path"]))["native_exit"] == 0 for p in child_end.values()))
        lanes[key] = {"scope": SCOPES[key], "actual_parent_wait": waits[key], "original_native_waits": child_end,
                      "original_lane_result": R.pin(report) if report.is_file() else None, "success": success}
    result = {"status": "BOTH_ORIGINAL_LANES_PASSED" if all(x["success"] for x in lanes.values()) else "LANE_FAILURE_PRESERVED",
              "slot": ref, "lease": doc["predecessor"]["lease"], "lanes": lanes, "formal_credit": 0}
    return write(workspace / "PAIR_RESULT.json", result), 0 if result["status"] == "BOTH_ORIGINAL_LANES_PASSED" else 1


def release(workspace, lock, pair_ref):
    result = L11.reference(pair_ref, workspace / "PAIR_RESULT.json")
    R.need(set(result["lanes"]) == set(SCOPES), "BOTH_EXACT_PAIRED_PARENT_TERMINALS_REQUIRED")
    required = {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "pair_result": pair_ref,
                "lease": result["lease"], "closed": True}
    waits = []
    for key, lane in result["lanes"].items():
        folder = workspace / key
        terminal = L11.reference(lane["actual_parent_wait"], folder / "WAIT.json")
        waits.append(L11.stamp(terminal["at"]))
        if terminal["source"] == "ACTUAL_PARENT_WAIT":
            launched = L11.reference(terminal["launch"], folder / "LAUNCH.json")
            R.need(terminal["pid"] == launched["pid"] and launched["lane"] == terminal["lane"] == key
                   and type(terminal["native_exit"]) is int and launched["inode"] ==
                   [result["lease"]["device"], result["lease"]["inode"]], "ORIGINAL_PAIR_CHILD_WAIT_OR_INODE_DRIFT")
            R.need(R.pin(folder / "stdout.log") == terminal["stdout"] and R.pin(folder / "stderr.log") == terminal["stderr"],
                   "PAIR_PARENT_LOG_DRIFT")
        else:
            R.need(terminal["source"] == "SUBPROCESS_SPAWN_ERROR" and terminal["lane"] == key,
                   "TRUE_SPAWN_FAILURE_OR_WAIT_REQUIRED")
    path = workspace / "SAME_INODE_RELEASE.json"
    if path.exists():
        saved = R.read(path)
        R.need(all(saved[k] == v for k, v in required.items())
               and max(waits) <= L11.stamp(saved["acquired_at"]) <= L11.stamp(saved["closed_at"]),
               "EXISTING_RELEASE_MISMATCH")
        return R.pin(path)
    fd = os.open(lock, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:
        st = os.fstat(fd)
        R.need(result["lease"] == {"path": str(lock), "device": st.st_dev, "inode": st.st_ino},
               "RELEASE_REQUIRES_IDENTICAL_LOCK_INODE")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise L11.Pending("WAITING_FOR_BOTH_PARENTS_AND_ORIGINAL_INODE_TO_CLOSE") from error
        acquired = now()
    finally:
        os.close(fd)
    R.need(max(waits) <= acquired, "PAIR_WAIT_MUST_PRECEDE_RELEASE")
    return write(path, required | {"acquired_at": acquired.isoformat(), "closed_at": now().isoformat()})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", nargs="?", default="preview", choices=("preview", "order-fields", "attach", "lane-188808", "release"))
    cli.add_argument("--attempt", default="attempt-001")
    cli.add_argument("--slot-sha256")
    cli.add_argument("--lease-fd", type=int)
    args = cli.parse_args()
    code = 0
    if args.mode in ("preview", "order-fields"):
        R.protected_reads()
        source_pins()
        pristine()
        result = {"pair_slot": fields(args.attempt), "lane11_order": L11.order_contract(args.attempt)}
    elif args.mode == "release":
        ref, doc = slot(args.attempt, args.slot_sha256)
        workspace = attempt_path(args.attempt) / "RUN"
        pair = R.pin(workspace / "PAIR_RESULT.json")
        snapshot = L11.reference(pair, workspace / "PAIR_RESULT.json")
        R.need(snapshot["slot"] == ref and snapshot["lease"] == doc["predecessor"]["lease"]
               and set(snapshot["lanes"]) == set(SCOPES), "EXACT_PAIRED_RESULT_REQUIRED")
        result = release(workspace, LOCK, pair)
    else:
        R.need(args.lease_fd is not None and args.slot_sha256, "INHERITED_FD_AND_EXACT_SLOT_REQUIRED")
        if args.mode == "lane-188808":
            result = lane10(args.attempt, args.slot_sha256, args.lease_fd)
        else:
            result, code = run(args.attempt, args.slot_sha256, args.lease_fd)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except L11.Pending as error:
        print(json.dumps({"status": "PENDING_NO_COMPUTE", "reason": str(error), "production_started": False}))
        raise SystemExit(75)
    except (ValueError, OSError, KeyError, AssertionError) as error:
        print(json.dumps({"status": "FAILED_PRESERVE", "reason": str(error)}), file=sys.stderr)
        raise SystemExit(1)

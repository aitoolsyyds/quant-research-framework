"""Invoke original technical and fiscal terminal checkers without a shared lock or writes."""
import importlib.util
import json
import os
from pathlib import Path
import sys


HOME = Path(__file__).resolve().parent
LANES = HOME.parents[1]
TECH = LANES / "technical/after_cross15_parallel_candidate"
WAVE23 = LANES / "fiscal/wave23_candidate"
LOCK = LANES / "v12-heavy.lock"
TAG = "CROSS176_ORIGINAL_READBACK "


def guard(event, args):
    if event in {"fcntl.flock", "fcntl.lockf", "os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink", "os.rmdir"}:
        raise ValueError("READ_ONLY_PREDECESSOR_REPLAY:" + event)
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path == LOCK or (args[2] and args[2] & (os.O_CREAT | os.O_TRUNC | os.O_RDWR | os.O_WRONLY | os.O_APPEND)):
            raise ValueError("READ_ONLY_PREDECESSOR_REPLAY:" + path.name)
    if event == "subprocess.Popen":
        argv = args[1]
        allow_cross = (len(argv) == 6 and list(argv[:5]) == [
            sys.executable, "-I", "-B", str(TECH / "cross_proof.py"), "original-review"]
            and argv[5] in {"attempt-001", "attempt-002"})
        resource_probes = (["/usr/sbin/sysctl", "-n", "hw.memsize"], ["/usr/bin/memory_pressure", "-Q"])
        if Path(argv[0]).name not in {"lsof", "ps"} and not allow_cross and list(argv) not in resource_probes:
            raise ValueError("READ_ONLY_PREDECESSOR_STATUS_COMMAND_REQUIRED:" + str(argv))


def load(path, label):
    spec = importlib.util.spec_from_file_location(label, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[label] = module
    spec.loader.exec_module(module)
    return module


def technical():
    sys.path.insert(0, str(WAVE23))
    import controller

    sys.path.insert(0, str(TECH))
    import cross_proof
    import managed

    if Path(managed.__file__).resolve() != TECH / "managed.py":
        raise ValueError("TECHNICAL_MANAGED_NAMESPACE_DRIFT")
    crossing = cross_proof.predecessor()
    refs, clock = controller.checked_technical(managed, crossing)
    p = managed.P
    proof = p.read(Path(refs["proof"]["native_result"]["path"]))
    phases = []
    for outcome in proof["outcomes"]:
        native = outcome["native"]
        owner = TECH / f"2010_03_{native}"
        tasks = [(f"{native}_segment{i:03d}", "compute") for i in range(1, 7)]
        tasks.append((f"{native}_isolated_check", "check"))
        rows = {}
        for task, role in tasks:
            phase_home = owner / "native" / task
            wait_ref = p.pin(phase_home / f"{role}.exit.json")
            receipt = p.read(Path(wait_ref["path"]))
            launch = p.read(phase_home / f"{role}.launch.json")
            if role == "compute":
                actual = managed.native.launch.E.original.phase(owner, task, role)
                if actual["exit"] != wait_ref or actual["pid"] != receipt["pid"]:
                    raise ValueError("ORIGINAL_TECHNICAL_COMPUTE_RECEIPT_DRIFT:" + task)
            elif launch["argv"] != [sys.executable, "-B", "-u", str(TECH / "check_wave3.py"), str(native)]:
                raise ValueError("ORIGINAL_INDEPENDENT_TECHNICAL_B_ARGV_DRIFT")
            if not (type(receipt["native_exit"]) is int and receipt["native_exit"] == 0
                    and receipt["source"] == "OWN_SUBPROCESS_WAIT" and receipt["reason"] is None
                    and receipt["pid"] == launch["pid"] and receipt["identity"] == launch["identity"]
                    and launch["shared_lock"] == clock["lock"]["path"] and launch["lock_fd_inherited"] is True):
                raise ValueError("ORIGINAL_TECHNICAL_PHASE_WAIT_OR_LEASE_DRIFT:" + task)
            rows[task] = wait_ref
        phases.append({"native": native, "exits": rows})
    return {"cross": crossing, "technical": refs, "clock": clock, "actual_phases": phases}


def fiscal():
    sys.path.insert(0, str(WAVE23))
    managed = load(WAVE23 / "managed.py", "_cross176_original_wave23_native")
    result = managed.collect(managed.runtime(), publish=False)
    if result.get("path") != str(managed.BOARD / "NATIVE_TERMINAL_READBACK.json"):
        raise ValueError("ORIGINAL_WAVE23_TERMINAL_MUST_BE_SEALED")
    return result


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] in (["technical"], ["fiscal"])
    sys.addaudithook(guard)
    print(TAG + json.dumps({"technical": technical, "fiscal": fiscal}[sys.argv[1]](), ensure_ascii=False))

"""Run the actual dispatcher and phase launcher against inert local subprocesses."""

from contextlib import redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
from pathlib import Path
from tempfile import mkdtemp
from types import FunctionType, SimpleNamespace
from hashlib import sha256
import json
import os
import shutil
import sys


HERE = Path(__file__).resolve().parent
PROBE = """import json, os, pathlib, sys
assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
mode, *args = sys.argv[1:]
assert mode in {'run', 'child'}
if mode == 'child':
    phase, fd, stage = args
    assert phase in {'compute', 'check'} and os.fstat(int(fd)).st_size == 19
    receipt = {'pid':os.getpid(), 'at':'2026-12-09T05:00:01+00:00','ppid':os.getppid(), 'pgid':os.getpgid(0),
               'start_identity':'private-isolated-argv-fixture', 'staged_sha256':stage,
               'inherited_lock_inode':os.fstat(int(fd)).st_ino, 'inherited_lock_device':os.fstat(int(fd)).st_dev}
    pathlib.Path(__file__).with_name(phase + '.identity.json').write_text(json.dumps(receipt))
print(json.dumps({'isolated':sys.flags.isolated,'dont_write_bytecode':sys.flags.dont_write_bytecode,'mode':mode,'pid':os.getpid()}))
"""


def write(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False), encoding="utf-8")
    return pin(path)


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def main():
    fixture = Path(mkdtemp(prefix="argv-private-", dir=HERE))
    probe = fixture / "inert_endpoint.py"
    probe.write_text(PROBE)
    fd_path = fixture / "private_descriptor"
    fd_path.write_bytes(b"fixture-19-bytes-ok")
    original_path = HERE / "managed.py"
    spec = spec_from_file_location("_wave31_retry002_verify_argv", original_path)
    m = module_from_spec(spec)
    sys.modules[spec.name] = m
    spec.loader.exec_module(m)

    def audit(event, args):
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0]))
            assert path.name != "v12-heavy.lock" and path.suffix not in (".parquet", ".gz")
            if args[2] & (os.O_CREAT | os.O_TRUNC | os.O_APPEND | os.O_WRONLY | os.O_RDWR):
                assert path.is_relative_to(fixture) or path == Path(os.devnull), str(path)
        assert not event.startswith(("socket.", "fcntl."))
        if event == "subprocess.Popen":
            assert args[1][:5] == [sys.executable, "-I", "-B", "-u", str(probe)], args[1]

    runtime = m.runtime()
    phase = runtime["load"]("_wave18_original_phase_supervisor", runtime["SUPERVISOR"],
                            runtime["PINNED_CODE"][runtime["SUPERVISOR"]])
    sys.addaudithook(audit)
    a = SimpleNamespace(PYTHON=sys.executable, read=read, pin=pin, checked=lambda ref: Path(ref["path"]),
        save=write, now=lambda: "2026-12-09T05:00:01+00:00", process_identity=lambda pid: (pid, "private-isolated-argv-fixture"),
        digest=lambda cmd: sha256(json.dumps(cmd).encode()).hexdigest())
    stage = write(fixture / "STAGE_FIXTURE.json", {"private": "stage"})
    order = write(fixture / "ORDER_FIXTURE.json", {"private": "order"})
    parent = fixture / "parent"
    scope = dict(runtime) | {"A": a, "BOARD": parent, "CODE": probe, "save": write,
                              "pre_admission": lambda *_: (None, stage, None, order)}
    source = runtime["dispatch"]
    dispatch = FunctionType(source.__code__, scope, source.__name__, source.__defaults__, source.__closure__)
    with redirect_stdout(StringIO()):
        assert dispatch(stage["sha256"], order["sha256"]) == 0
    parent_argv = read(parent / "LAUNCH.json")["argv"]
    parent_actual = read(parent / "native.stdout")
    assert parent_actual["isolated"] == parent_actual["dont_write_bytecode"] == 1
    verify = m.saved_parent(parent, probe, sys.executable, stage, order, lambda _: None)
    assert verify[1]["native_exit"] == 0

    phase.A, phase.CODE, phase.RUN = a, probe, fixture
    records = {}
    with fd_path.open("rb") as fd:
        info = os.fstat(fd.fileno())
        admitted = {"lock_device": info.st_dev, "lock_inode": info.st_ino}
        for lane in ("compute", "check"):
            with redirect_stdout(StringIO()):
                assert phase.launch(lane, fd, stage["sha256"]) == 0
            actual = read(fixture / (lane + ".log"))
            assert actual["isolated"] == actual["dont_write_bytecode"] == 1
            proof = runtime["ENGINE"].read_proof(SimpleNamespace(A=a, RUN=fixture, CODE=probe), lane, admitted, stage)
            records[lane] = {"actual": actual, "receipt": proof, "argv": read(fixture / (lane + ".launch.json"))["argv"]}

    old_parent = fixture / "legacy_parent"
    shutil.copytree(parent, old_parent)
    previous = read(old_parent / "LAUNCH.json")
    wait = read(old_parent / "WAIT.json")
    previous["argv"].remove("-I")
    wait["launch"] = write(old_parent / "LAUNCH.json", previous)
    wait["stdout"], wait["stderr"] = pin(old_parent / "native.stdout"), pin(old_parent / "native.stderr")
    write(old_parent / "WAIT.json", wait)
    try:
        m.saved_parent(old_parent, probe, sys.executable, stage, order, lambda _: None)
    except ValueError as error:
        assert "ACTUAL_PARENT_CUSTODY_MISMATCH" in str(error)
    else:
        raise AssertionError("old non-isolated parent accepted")

    old_phase = fixture / "legacy_phase"
    old_phase.mkdir()
    for name in ("compute.launch.json", "compute.exit.json", "compute.identity.json"):
        shutil.copyfile(fixture / name, old_phase / name)
    launch_path = old_phase / "compute.launch.json"
    launch = read(launch_path)
    launch["argv"].remove("-I")
    launch["argv_sha256"] = a.digest(launch["argv"])
    wait_path = old_phase / "compute.exit.json"
    wait = read(wait_path)
    wait["argv"], wait["argv_sha256"] = launch["argv"], launch["argv_sha256"]
    wait["launched"] = write(launch_path, launch)
    write(wait_path, wait)
    try:
        runtime["ENGINE"].read_proof(SimpleNamespace(A=a, RUN=old_phase, CODE=probe), "compute", admitted, stage)
    except AssertionError:
        pass
    else:
        raise AssertionError("old non-isolated phase accepted")

    assert not m.HOME.exists()
    print(json.dumps({"status": "RETRY002_ACTUAL_PRIVATE_ISOLATED_DISPATCH_AND_BOTH_PHASES_PASSED",
                      "fixture": str(fixture), "parent_argv": parent_argv, "parent_actual": parent_actual,
                      "phases": records, "old_nonisolated_parent_refused": True, "old_nonisolated_phase_refused": True,
                      "production_lock_opened": False, "production_stage_exists": False, "issued": False},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

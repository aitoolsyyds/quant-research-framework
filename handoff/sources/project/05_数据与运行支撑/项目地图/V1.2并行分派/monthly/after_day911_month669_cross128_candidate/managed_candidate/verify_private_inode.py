"""Run the inherited paired waiter on one private inode and inert child processes."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import contract as c
import controller as ctl
import release

ROOT = Path(mkdtemp(prefix="private-inode-", dir=HERE))
LOCK = ROOT / "private.lock"
SCOPE = ROOT / "stub.py"
LOCK.touch()
SCOPE.write_text("""import json, os, sys
from pathlib import Path
role, fd, mode, marker = sys.argv[1:]
s = os.fstat(int(fd))
if role == "daily" and mode == "good":
    Path(marker).write_text(str(os.getpid()))
print(json.dumps({"role":role,"device":s.st_dev,"inode":s.st_ino}), flush=True)
""")
INODE = c.lock_stat(LOCK)


def audit(event, args):
    if event == "subprocess.Popen":
        argv = list(args[1])
        if argv == ["lsof", "-nP", "-t", "--", str(LOCK)]:
            return
        c.need(argv[:5] == [str(c.PY), "-I", "-B", "-u", str(SCOPE)] and len(argv) == 9
               and Path(argv[-1]).parent.parent == ROOT, "ONLY_INERT_PRIVATE_CHILD_ALLOWED")
    if event.startswith("socket."):
        raise PermissionError("ONLY_OFFLINE_PRIVATE_FIXTURE")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        c.need(path.suffix != ".lock" or path == LOCK, "ONLY_PRIVATE_LOCK_MAY_OPEN")
        c.need(path.suffix not in {".parquet", ".npz", ".npy", ".zip", ".gz", ".csv", ".zst"},
               "NO_NUMERIC_PAYLOAD_IN_PRIVATE_INODE_REPLAY")
        if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
            c.need(path.is_relative_to(ROOT) or path == Path(os.devnull), "PRIVATE_FIXTURE_WRITE_ONLY")
    if event in ("os.mkdir", "os.link", "os.rename", "os.unlink", "os.remove"):
        c.need(all(Path(arg).resolve().is_relative_to(ROOT) for arg in args[:2] if isinstance(arg, (str, bytes, Path))),
               "PRIVATE_FIXTURE_MUTATIONS_ONLY")


def check(mode, joined):
    job = ROOT / mode
    job.mkdir()
    marker = job / "prepared"
    expiry = time.monotonic() + 6

    def command(role, fd):
        return [str(c.PY), "-I", "-B", "-u", str(SCOPE), role, str(fd), mode, str(marker)], expiry

    def monthly(fd, acquisition, launch, plan):
        c.need(marker.is_file() and c.read_pin(launch)["pid"] == plan["observed_daily_pid"],
               "PRIVATE_MONTH_MUST_FOLLOW_ACTUAL_DAILY_MARKER")
        return command("month", fd)

    def collect(role, settled, plan):
        observed = c.read_pin(settled["stdout"])
        c.need(observed == {"role": role, "device": INODE["device"], "inode": INODE["inode"]},
               "PRIVATE_CHILD_GOT_DIFFERENT_INODE")
        return observed

    def prepare(pid):
        return {"observed_daily_pid": int(marker.read_text())} if marker.is_file() else None

    with redirect_stdout(io.StringIO()):
        rc = joined(job, LOCK, lambda pid: [pid, "private-inert"], [], lambda fd, _: command("daily", fd),
                    prepare, monthly, collect, expiry, synthetic=True)
    result = c.read(job / "RESULT.json")
    c.need(result["production"] is False and result["formal_write"] is False and result["shared_fd_closed"],
           "PRIVATE_SUPERVISOR_EFFECT_BOUNDARY")
    c.need(result["drain"]["all_other_openers_gone"] and result["drain"]["other_openers"] == [], "PRIVATE_OPENERS_REMAIN")
    if mode == "good":
        c.need(rc == 0 and set(result["business"]) == {"daily", "month"}, "PRIVATE_ORIGINAL_PAIR_FAILED")
    else:
        c.need(rc == 1 and not (job / "month.launch.json").exists()
               and result["problems"]["daily_preparation"] == "DAY_FINAL_PLAN_ABSENT_NO_MONTH_DISPATCH", "MONTH_LAUNCHED_TOO_EARLY")
    wait = ROOT / mode / "WAIT.json"
    window = ctl.seal(wait, {"at": ctl.now(), "source": "INERT_PRIVATE_TEST_WRAPPER"})
    result_ref = c.pin(job / "RESULT.json")
    lease = c.read_pin(result["acquisition"])
    opened = release.release_once(job, window, result_ref, lease, lock=LOCK, budget=1)
    c.need(release.release_once(job, window, result_ref, lease, lock=LOCK, budget=1) == opened,
           "PRIVATE_REPLAY_CHANGED_RELEASE")
    return {"actual_exit": rc, "result": result_ref, "closed_same_inode": opened,
            "month_launched": (job / "month.launch.json").exists()}


if __name__ == "__main__":
    c.need(sys.flags.isolated and sys.flags.dont_write_bytecode, "ISOLATED_PRIVATE_INODE_ONLY")
    sys.addaudithook(audit)
    original_source = c.pinned(c.W24, "61f00305ce9ce71e0108dd52766cb83550b363f2bba3c080a9beec23e9c632b1")
    callbacks = ctl.engine({"original_parent_source": original_source})
    answer = {"scope": "inert private same-inode only", "good": check("good", callbacks.joined),
              "missing_daily_plan": check("no-plan", callbacks.joined),
              "production_started": False, "production_lock_opened": False, "formal_written": False}
    print(json.dumps(answer, indent=2, ensure_ascii=False))

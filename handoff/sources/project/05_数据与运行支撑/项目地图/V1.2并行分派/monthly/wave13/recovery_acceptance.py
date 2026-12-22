"""Exercise the explicit phase API through real synthetic child processes and flock."""
import fcntl
from pathlib import Path
import os
import shutil
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from acceptance import CATALOG, HERE, SCRIPT, SCOPE, configure, doc, ref, require, seal

MODE = "inherited-pair"
SELF = Path(__file__).resolve()


def other(path):
    child = subprocess.run([sys.executable, "-B", str(SELF), "probe", str(path)],
                           capture_output=True, text=True, timeout=5, check=True)
    return child.stdout.strip()


def actor(role, path):
    with path.open("rb") as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("DENIED", flush=True)
            return
        if role == "hold":
            print(os.getpid(), flush=True)
            require(sys.stdin.read(1) == "q", "HOLD_COMMAND")
        else:
            print("ACQUIRED", flush=True)


def monthly(root, fd, tested_path, attempt, mode, log):
    argv = [sys.executable, "-B", str(SCRIPT), "child-month", str(root), str(fd), str(tested_path),
            str(attempt), mode]
    with log.open("xb") as output:
        child = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                                 pass_fds=(fd,), start_new_session=True)
    return child, argv


def locked_file(path):
    file = path.open("rb")
    try:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        file.close()
        raise
    return file


def wait_until(path, process=None):
    deadline = time.monotonic() + 8
    while not path.is_file():
        require(process is None or process.poll() is None, f"Process ended before {path.name}")
        require(time.monotonic() < deadline, f"Timed out waiting for {path.name}")
        time.sleep(0.02)


def mode_preserving_retry(root, catalog):
    configure(root, MODE, catalog)
    place = root / "month"
    shared = root / "synthetic-production.lock"
    worker = place / "synthetic_adapter.py"
    source = worker.read_text()
    hook = '        exclusive_json(output/"computed_at.json",{"finished_ns":time.monotonic_ns()})'
    require(source.count(hook) == 1, "SYNTHETIC_RESUME_HOOK_MISSING")
    source = source.replace(hook, '''        checkpoint = output/"PART.json"
        if ATTEMPT == "1":
            exclusive_json(checkpoint, {"x": 3})
            time.sleep(10)
            return 13
        if os.environ["PIPELINE_RUN_MODE"] != "checkpoint" or json.loads(checkpoint.read_bytes()) != {"x": 3}:
            raise RuntimeError("SYNTHETIC_CHECKPOINT_OR_MODE_CHANGED")
''' + hook)
    worker.write_text(source)
    policy_file = place / "policy.json"
    policy = doc(policy_file)
    for item in policy["entries"]:
        for pin in item["pins"]:
            if pin["path"] == str(worker):
                pin["sha256"] = ref(worker)["sha256"]
    policy_file.unlink()
    seal(policy_file, policy)
    (place / "FIXTURE_RELEASE").touch()
    scope = SCOPE["month"]
    output = place / "outputs" / scope
    prefix = place / "state" / "attempts" / scope
    local = place / "state/scheduler.lock"
    part = output / "PART.json"
    with locked_file(shared) as fd:
        first, argv1 = monthly(root, fd.fileno(), shared, 1, "fresh", root / "first.log")
        try:
            wait_until(part, first)
            checkpoint = ref(part)
            started = doc(output / "observed_compute.json")
            require(other(shared) == other(local) == "DENIED", "Third process acquired a live phase lock")
            first.send_signal(signal.SIGTERM)
            status1 = first.wait(timeout=10)
        finally:
            if first.poll() is None:
                first.terminate()
                first.wait(timeout=10)
        record1 = doc(prefix / "compute-001/exit.json")
        require(status1 != 0 and record1["supervisor_exit"] != 0
                and record1["mode"] == "fresh" and "KeyboardInterrupt" in record1["reason"],
                "Interrupted attempt did not produce its own native failure")
        require(other(shared) == "DENIED" and other(local) == "ACQUIRED", "Unexpected locks after interrupted phase")
    require(other(shared) == "ACQUIRED", "Global lock did not release after interrupted parent closed")
    first_observation = output / "observed_compute.json"
    first_observation.rename(output / "observed_compute_first.json")
    with locked_file(shared) as fd:
        second, argv2 = monthly(root, fd.fileno(), shared, 2, "checkpoint", root / "second.log")
        try:
            status2 = second.wait(timeout=12)
        finally:
            if second.poll() is None:
                second.terminate()
                second.wait(timeout=10)
        require(status2 == 0, (root / "second.log").read_text())
    record2 = doc(prefix / "compute-002/exit.json")
    checked = doc(prefix / "check-002/exit.json")
    receipt = doc(prefix / "check-002/receipt.json")
    require(ref(part) == checkpoint and receipt["status"] == "passed" and receipt["complete"] is True
            and all(r["mode"] == "checkpoint" and r["native_exit"] == r["supervisor_exit"] == 0
                    for r in (record2, checked)), "Native inherited resume did not preserve checkpoint")
    require(other(shared) == other(local) == "ACQUIRED", "Lease not available after resume")
    return {
        "interruption": {"argv": argv1, "entry_pid": first.pid, "entry_exit": status1, "signal": "SIGTERM",
                         "writer_observation": started, "compute": record1},
        "resume": {"argv": argv2, "entry_pid": second.pid, "entry_exit": status2, "compute": record2, "check": checked,
                   "receipt_counts": receipt["observed"]["counts"]},
        "checkpoint_before": checkpoint, "checkpoint_after": ref(part), "lease_probes_used_separate_processes": True,
        "locks_denied_while_first_writer_active": ["production", "private"],
        "locks_available_after_resume": ["production", "private"],
    }


def reject(root, catalog, case):
    configure(root, MODE, catalog)
    path = root / "synthetic-production.lock"
    tested = path
    holder = None
    if case == "different_inode":
        tested = root / "another.lock"
        tested.touch()
    elif case == "noncanonical_alias":
        tested = root / "alias.lock"
        tested.symlink_to(path)
    elif case == "inside_private_state":
        state = root / "month/state"
        state.mkdir()
        path = tested = state / "outside-is-required.lock"
        path.touch()
    elif case == "foreign_owner":
        holder = subprocess.Popen([sys.executable, "-B", str(SELF), "hold", str(path)],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    expected = {
        "different_inode": "PRODUCTION_LEASE_FILE_IDENTITY",
        "noncanonical_alias": "NONCANONICAL_PATH",
        "inside_private_state": "PRODUCTION_LEASE_IS_INSIDE_PRIVATE_STATE",
        "unheld": "PRODUCTION_LEASE_WAS_NOT_HELD",
        "foreign_owner": "PRODUCTION_LEASE_NOT_OWNED_BY_DESCRIPTOR",
    }[case]
    owner = None
    try:
        if holder:
            owner = int(holder.stdout.readline().strip())
            require(owner == holder.pid and other(path) == "DENIED", "Third-party holder not proven")
        needs_lock = case not in {"unheld", "foreign_owner"}
        with locked_file(path) if needs_lock else path.open("rb") as fd:
            child, argv = monthly(root, fd.fileno(), tested, 1, "fresh", root / "reject.log")
            try:
                code = child.wait(timeout=8)
            finally:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=10)
            log = (root / "reject.log").read_text()
            require(code == 1 and expected in log and not (root / "month/state/attempts").exists()
                    and not (root / "month/outputs" / SCOPE["month"]).exists(), f"Unexpected rejection {case}: {log}")
            require(other(path) == ("ACQUIRED" if case == "unheld" else "DENIED"),
                    "Rejection changed actual lease ownership")
    finally:
        if holder:
            holder.communicate("q", timeout=5)
            require(holder.returncode == 0, "Third-party holder did not exit normally")
    require(other(path) == "ACQUIRED", "Lease did not release on the real holder's exit")
    return {"argv": argv, "exit": code, "reason": expected, "third_party_holder_pid": owner,
            "third_party_holder_exit": holder.returncode if holder else None, "no_native_launch": True}


def retain(root, archive):
    archive.mkdir()
    rows = []
    for source in sorted(root.rglob("*")):
        if not source.is_file():
            continue
        key = source.relative_to(root)
        keep = source.name.endswith(".log") or "attempts" in key.parts or (
            "outputs" in key.parts and source.suffix == ".json")
        if not keep:
            continue
        target = archive / key
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        origin, copy = ref(source), ref(target)
        require(origin["sha256"] == copy["sha256"], "Native archive did not preserve bytes")
        rows.append({"native_path": str(source), "archived": copy})
    return rows


def execute(digest, report):
    require(ref(CATALOG)["sha256"] == digest, "UNAPPROVED_VERSION_CATALOG")
    require(report.parent == HERE and report.name.startswith("SANDBOX_"), "SANDBOX_REPORT_PATH_REQUIRED")
    archive = report.with_suffix(".native")
    require(not report.exists() and not archive.exists(), "USE_NEW_SANDBOX_REPORT_NAME")
    catalog = doc(CATALOG)
    names = ("different_inode", "noncanonical_alias", "inside_private_state", "unheld", "foreign_owner")
    with TemporaryDirectory(prefix="monthly-daily-integration-") as tmp:
        root = Path(tmp).resolve()
        def case_root(name):
            path = root / f"monthly-daily-integration-{name}"
            path.mkdir()
            return path
        resume = mode_preserving_retry(case_root("resume"), catalog)
        rejections = {name: reject(case_root(name), catalog, name) for name in names}
        results = {"status":"PASS_SYNTHETIC_RESUME_AND_REJECTIONS", "catalog":ref(CATALOG), "recovery":resume,
                   "rejections":rejections, "native_artifacts":retain(root, archive), "synthetic_only":True}
    seal(report, results)
    print(ref(report))


if __name__ == "__main__":
    action, *args = sys.argv[1:]
    if action == "run":
        execute(args[0], Path(args[1]).resolve())
    else:
        require(action in {"probe", "hold"}, "UNKNOWN_COMMAND")
        actor(action, Path(args[0]))

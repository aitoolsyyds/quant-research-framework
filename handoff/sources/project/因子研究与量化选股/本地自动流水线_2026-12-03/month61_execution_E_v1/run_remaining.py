"""Serially invoke the existing native supervisor for the prepared fifteen annual jobs."""
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import signal
import sys
import time

HOME = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("_month61_remaining_supervisor",
    HOME.parent / "tech265_capacity_native_run_v1/run_once.py")
supervisor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(supervisor)
for signum in (signal.SIGINT, signal.SIGHUP, signal.SIGTERM):
    signal.signal(signum, supervisor.stop)
supervisor.ATTEMPT = 1
root = HOME / "native_state"
results = []
for year in range(2011, 2026):
    scope = f"month61.14.{year}"
    node = json.loads((HOME / (scope + ".native_plan.json")).read_bytes())
    supervisor.HERE = HOME / (scope + ".native_run")
    supervisor.HERE.mkdir()
    supervisor.ID = scope
    start = time.monotonic()
    record = dict(scope=scope, runner_pid=os.getpid(), sqlite_written=False, effects=False)
    try:
        for phase in ("compute", "check"):
            with (supervisor.HERE / (phase + ".lock")).open("xb") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                receipt = supervisor.phase(root, node, phase, lock.fileno())
            if phase == "check":
                identity = supervisor.checked_receipt(receipt, node)
        record.update(status="NATIVE_COMPUTE_AND_CHECK_PASSED", receipt=str(receipt), output_identity=identity)
    except Exception as error:
        record.update(status="NOT_PASSED_ISOLATED", error=repr(error))
    record["wall_seconds"] = time.monotonic() - start
    supervisor.write_marker(supervisor.HERE / "TERMINAL.json", record)
    results.append(record)
    print(json.dumps(record, ensure_ascii=False), flush=True)
supervisor.write_marker(HOME / "REMAINING_TERMINAL.json", dict(
    results=results, passed=sum(r["status"] == "NATIVE_COMPUTE_AND_CHECK_PASSED" for r in results),
    sqlite_written=False, effects=False))

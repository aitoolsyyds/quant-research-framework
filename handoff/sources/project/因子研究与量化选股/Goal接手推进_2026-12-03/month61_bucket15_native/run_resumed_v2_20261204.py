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
    Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/本地自动流水线_2026-12-03/tech265_capacity_native_run_v1/run_once.py'))
supervisor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(supervisor)
for signum in (signal.SIGINT, signal.SIGHUP, signal.SIGTERM):
    signal.signal(signum, supervisor.stop)
supervisor.ATTEMPT = 1
root = HOME / "native_state"
from hashlib import sha256
from processes import process_identity
pins=json.loads((HOME/'PLAN_PINS.json').read_bytes())
wait={'pid':27365,'identity':(27365, 'd333b27253577c0da65134e5daeaa61643d79f0a5d31ddc16d5f16561f469c4f')}
while process_identity(wait['pid']) is not None:
    supervisor.require(process_identity(wait['pid'])==wait['identity'],'RESOURCE_OWNER_PID_REUSED')
    time.sleep(10)
supervisor.require(Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/fiscal_orphan_adoption_2026-12-04/TERMINAL.json').is_file(),'ORPHAN_CHECK_NOT_FINISHED')
for name,digest in pins.items():
    supervisor.require(sha256(Path(name).read_bytes()).hexdigest()==digest,'NATIVE_PLAN_DRIFT')
results = []
for year in range(2010, 2026):
    scope = f"month61.15.{year}"
    node = json.loads((HOME / (scope + ".native_plan.json")).read_bytes())
    supervisor.HERE = HOME / (scope + ".native_run_v2")
    supervisor.HERE.mkdir()
    supervisor.ID = scope
    start = time.monotonic()
    record = dict(scope=scope, runner_pid=os.getpid(), sqlite_written=False, effects=False)
    try:
        for phase in ("compute", "check"):
            for reference in node["task"]["inputs"] + node["code_pins"]:
                actual_ref=reference
                if reference['path']=='/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python':
                    real=Path(reference['path']).resolve()
                    supervisor.require(str(real)=='/Library/Frameworks/Python.framework/Versions/3.12/bin/python3.12','REGISTERED_INTERPRETER_TARGET_DRIFT')
                    actual_ref=reference|{'path':str(real)}
                supervisor.pinned(actual_ref)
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
    if record["status"] != "NATIVE_COMPUTE_AND_CHECK_PASSED":
        break
    print(json.dumps(record, ensure_ascii=False), flush=True)
supervisor.write_marker(HOME / "REMAINING_RESUMED_v2_TERMINAL.json", dict(
    results=results, passed=sum(r["status"] == "NATIVE_COMPUTE_AND_CHECK_PASSED" for r in results),
    sqlite_written=False, effects=False))

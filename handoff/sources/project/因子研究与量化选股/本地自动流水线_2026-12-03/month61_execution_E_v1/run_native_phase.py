"""Reuse the already running native worker supervisor for one MONTH61 phase."""
import fcntl
import importlib.util
import json
from pathlib import Path
import shutil
import sys

HOME = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("_month61_native_supervision",
    HOME.parent / "tech265_capacity_native_run_v1/run_once.py")
supervisor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(supervisor)
phase = sys.argv[1]
supervisor.require(phase in ("compute", "check"), "ONE_NATIVE_PHASE")
node = json.loads((HOME / "native_14_2010.json").read_bytes())
supervisor.HERE = HOME / "native_14_2010"
supervisor.HERE.mkdir(exist_ok=True)
supervisor.ID = node["task"]["id"]
supervisor.ATTEMPT = 1
root = HOME / "native_state"
root.mkdir(exist_ok=True)
(HOME / "runs").mkdir(exist_ok=True)
supervisor.require(shutil.disk_usage(HOME).free >= 8*(1 << 30) + 64*(1 << 20), "DISK_RESERVE")
with (supervisor.HERE / (phase + ".lock")).open("xb") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    receipt = supervisor.phase(root, node, phase, lock.fileno())
    if phase == "check":
        supervisor.checked_receipt(receipt, node)
    print("NATIVE_PHASE_COMPLETE", phase, receipt, flush=True)

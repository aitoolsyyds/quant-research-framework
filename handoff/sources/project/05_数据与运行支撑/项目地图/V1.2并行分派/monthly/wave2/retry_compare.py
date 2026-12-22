"""Resume only the A comparison after the failed import, reusing the pinned expectations."""
import fcntl
import os
from pathlib import Path
import signal
import sys

from resume_monthly import LOCK, NATIVE, PIPE, SCOPE, checked, doc, module, need, pin, save
import supplement

WORK = supplement.WORK
BASE = supplement.BASE
ATTEMPT = WORK / "compare-002"
EXPECTED_PATHS = (
    "bucket_34/verified_input_v1/input_receipt.json",
    "bucket_34/expected_v1/oracle_receipt.json",
    "bucket_34/expected_v1/readback_receipt.json",
)


def run():
    node = doc(BASE / f"{SCOPE}.native_plan.json")
    scope_state = Path("state/attempts") / SCOPE / "compute-001"
    prior_exits = {phase: WORK / phase / scope_state / "exit.json" for phase in supplement.PHASES}
    need(all(doc(prior_exits[p])["native_exit"] == 0 for p in ("input", "expected", "readback"))
         and doc(prior_exits["compare"])["native_exit"] == 1, "Exact retry input exits")
    failed_log = prior_exits["compare"].with_name("worker.log")
    need("ModuleNotFoundError: No module named 'annual'" in failed_log.read_text()
         and not (WORK / "EXPECTED_READY.json").exists(), "Different failure or partially written comparison")
    with LOCK.open("a") as heavy:
        fcntl.flock(heavy, fcntl.LOCK_EX | fcntl.LOCK_NB)
        ATTEMPT.mkdir()
        save(ATTEMPT / "RETAINED.json", {
            "prior_phases": {p: pin(path) for p, path in prior_exits.items()},
            "prior_comparison_error": pin(failed_log),
            "reused_artifacts": [pin(WORK / p) for p in EXPECTED_PATHS],
            "frozen_annual_module": doc(BASE / "PRELAUNCH.json")["frozen_scope_policy"],
            "changes": "Add original pinned annual module directory to comparison import lookup. Reuse all data, expected and readback files.",
        })
        native = module("_frozen_supplement_retry_supervisor", NATIVE)
        native.ID, native.ATTEMPT, native.HERE = SCOPE, 1, ATTEMPT
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, native.stop)
        os.environ["TMPDIR"] = str(WORK / "scratch")
        child_task = node["task"] | {
            "cwd": str(WORK), "outputs": [str(WORK)],
            "command": [sys.executable, "-B", "-u", str(Path(__file__).resolve()), "child"],
        }
        current = node | {"task": child_task, "work_resource": node["check_resource"]}
        native.phase(ATTEMPT / "state", current, "compute", heavy.fileno())


def child():
    retained = doc(ATTEMPT / "RETAINED.json")
    for ref in retained["reused_artifacts"]:
        checked(ref)
    policy = doc(checked(retained["frozen_annual_module"]))
    annual = checked(policy["code"]["annual"])
    need(annual == PIPE / "month61_autonomous_v1/annual.py", "Exact frozen annual module")
    sys.path.insert(0, str(annual.parent))
    supplement.child("compare")


if __name__ == "__main__":
    if sys.argv[1:] == ["child"]:
        child()
    elif sys.argv[1:] == ["run"]:
        run()
    else:
        raise SystemExit("Use run")

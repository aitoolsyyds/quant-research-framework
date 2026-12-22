"""Independently check both native years after the original runner exits."""
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess
import sys
import time

from follow_fiscal import publish
import run as technical

WORK = Path(__file__).resolve().parent
NATIVE_WAIT = WORK / "NATIVE_WAIT.json"
SUPPLEMENT_RESULT = WORK / "SUPPLEMENT_RESULT.json"


def terminal(follower):
    deadline = time.monotonic() + 10_800
    while time.monotonic() < deadline:
        if NATIVE_WAIT.is_file():
            observed = technical.P.read(NATIVE_WAIT)
            launch = WORK / "NATIVE_LAUNCH.json"
            assert observed["source"] == "ACTUAL_PARENT_WAIT"
            assert observed["launch"] == technical.P.pin(launch)
            launch_record = technical.P.read(launch)
            assert observed["pid"] == launch_record["pid"]
            assert launch_record["slot_sha256"] == technical.P.pin(technical.SLOT)["sha256"]
            return observed
        try:
            os.kill(follower, 0)
        except ProcessLookupError:
            if not NATIVE_WAIT.is_file():
                raise RuntimeError("NATIVE_FOLLOWER_EXITED_WITHOUT_TERMINAL_RECORD")
            continue
        time.sleep(5)
    raise TimeoutError("NATIVE_TERMINAL_RECORD_UNOBSERVED")


def run_supplements(follower):
    with (WORK / "follow_supplement.lock").open("a") as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("SUPPLEMENT_FOLLOWER_ALREADY_RUNNING", flush=True)
            return 75
        if SUPPLEMENT_RESULT.is_file():
            print("SUPPLEMENT_TERMINAL_ALREADY_RECORDED", flush=True)
            return 75
        print(f"WAITING_FOR_NATIVE_TERMINAL pid={os.getpid()} fiscal_follower={follower}", flush=True)
        native_wait = terminal(follower)
        evidence = {"at_started": datetime.now(timezone.utc).isoformat(),
                    "native_exit": native_wait["native_exit"], "native_wait": technical.P.pin(NATIVE_WAIT),
                    "formal_credit_delta": 0, "checks": []}
        if native_wait["native_exit"] != 0:
            publish(SUPPLEMENT_RESULT, {**evidence, "status": "ORIGINAL_NATIVE_FAILED"})
            return 2
        native_result = technical.P.read(technical.RESULT)
        assert native_result["status"] == "PASS_NATIVE_STRUCTURE_AND_ORIGINAL_CHECKS"
        assert native_result["slot"] == technical.P.pin(technical.SLOT)
        assert native_result["own_descriptor_closed"] and native_result["formal_credit"] == 0
        assert [row["native"] for row in native_result["completed"]] == list(technical.launch.CANDIDATES)
        evidence["native_result"] = technical.P.pin(technical.RESULT)
        for row in native_result["completed"]:
            number = row["native"]
            owner = technical.launch.configure(number)
            assert row["readback"] == technical.P.pin(owner / "READBACK.json")
            argv = [sys.executable, "-B", str(WORK / "supplement.py"), "verify", str(number)]
            with (WORK / f"supplement_{number}.log").open("xb") as log:
                process = subprocess.run(argv, stdout=log, stderr=subprocess.STDOUT, check=False)
            summary = owner / "independent_arithmetic/SUMMARY.json"
            passed = False
            if summary.is_file():
                result = technical.P.read(summary)
                passed = (process.returncode == 0 and result["status"] == "PASS_INDEPENDENT_SUPPLEMENT"
                          and result["target_comparisons"] == 5292 and result["native"] == number
                          and not result["failures"] and result["readback"] == row["readback"]
                          and result["formal_credit_delta"] == 0)
            evidence["checks"].append({"native": number, "exit": process.returncode, "passed": passed,
                                       "summary": technical.P.pin(summary) if summary.is_file() else None})
        passed = all(check["passed"] for check in evidence["checks"])
        publish(SUPPLEMENT_RESULT, {**evidence, "at_finished": datetime.now(timezone.utc).isoformat(),
                                    "status": "PASS_BOTH_SUPPLEMENTS" if passed else "SUPPLEMENT_ISSUES"})
        return 0 if passed else 2


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(run_supplements(int(sys.argv[1])))

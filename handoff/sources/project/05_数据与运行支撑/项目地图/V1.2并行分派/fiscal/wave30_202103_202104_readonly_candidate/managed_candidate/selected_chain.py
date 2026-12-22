"""Read the sealed predecessor gate with the exact original day/month launch schema."""
from hashlib import sha256
import inspect
import json
from pathlib import Path
import runpy
import sys

HERE = Path(__file__).resolve().parent
ORIGINAL = HERE.parent / "after_cross_day_month_candidate/preflight.py"
ORIGINAL_SHA = "189564b74826a76c7047e40dbdd715cc804a7f5c8abb6e0018064e1b828a5f98"
OLD_GATE = 'and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]'
NEW_GATE = "and original_pair_launch(launch, wait, final, wave29, inode)"


def original_pair_launch(launch, wait, final, wave29, inode):
    """WAIT owns the observation marker. The launch owns argv, PID, and clock."""
    grant = exact(pin(DAY_BOARD / "JOINT_SLOT.json"))
    req = exact(grant["request"], DAY_BOARD / "REQUEST.json")
    same = exact(final["same_inode_release"], DAY_BOARD / "SAME_INODE_RELEASE.json")
    flags = launch.get("argv", [])
    need(set(launch) == {"pid", "dispatcher_pid", "argv", "at"}
         and type(launch["pid"]) is type(launch["dispatcher_pid"]) is int
         and launch["pid"] > 0 and launch["dispatcher_pid"] > 0 and launch["dispatcher_pid"] != launch["pid"]
         and launch["pid"] == wait["pid"] == req["pid"] == grant["controller_pid"]
         and req["identity"] == grant["controller_identity"] and req["pair"] == grant["pair"] == PAIR
         and grant["issuer_chat"] == ISSUER and grant["shared_lock"] == inode
         and grant["fiscal_formal"] == wave29["final"]
         and flags[:-1] == [str(PROJECT / ".venv-qlib/bin/python"), "-I", "-B", "-u",
                            str(PAIR_HOME / "controller.py"), "parent", "--job", JOB, "--formal", wave29["final"]["path"],
                            "--formal-sha256", wave29["final"]["sha256"], "--contract-sha256",
                            grant["contract_sha256"], "--wait-seconds"]
         and req["contract_sha256"] == grant["contract_sha256"]
         and flags[-1].isascii() and flags[-1].isdigit() and int(flags[-1]) > 0
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and wait["controller_result"] == final["native_result"] == same["pair_result"]
         and final["native_wait"] == same["parent_actual_wait"]
         and wait["stdout"] == pin(DAY_BOARD / "parent.stdout")
         and wait["stderr"] == pin(DAY_BOARD / "parent.stderr"),
         "WAVE30_ACTUAL_DAY_MONTH_LAUNCH_WAIT_OR_LOGS_DRIFT")
    times(launch["at"], req["at"], grant["start_at"], wait["at"], same["acquired_at"], same["closed_at"])
    return True


def load():
    if ORIGINAL.resolve() != ORIGINAL or sha256(ORIGINAL.read_bytes()).hexdigest() != ORIGINAL_SHA:
        raise ValueError("WAVE30_SEALED_PREDECESSOR_SOURCE_DRIFT")
    baseline = runpy.run_path(str(ORIGINAL))["main"]
    ns = baseline.__globals__
    source = inspect.getsource(ns["native_day"])
    if source.count(OLD_GATE) != 1:
        raise ValueError("WAVE30_EXACT_ORIGINAL_DAY_MONTH_SCHEMA_SITE_DRIFT")
    ns["original_pair_launch"] = type(original_pair_launch)(original_pair_launch.__code__, ns)
    exec(compile(source.replace(OLD_GATE, NEW_GATE, 1), str(ORIGINAL), "exec"), ns)
    return baseline


if __name__ == "__main__":
    try:
        result, code = load()()
    except (ValueError, KeyError, OSError, TypeError, AssertionError) as error:
        result, code = {"status": "READ_ONLY_REFUSED_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
